package mongo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	mongooptions "go.mongodb.org/mongo-driver/mongo/options"
	"xiaoshiai.cn/common/errors"
	"xiaoshiai.cn/store"
)

// patchField is one decoded field edit of a Mongo-supported patch.
type patchField struct {
	Column   string
	Path     []string
	Value    any
	Remove   bool
	FromPath []string
}

// patchTest is one JSON Patch "test" condition.
type patchTest struct {
	Path  []string
	Value any
}

// fieldPatch applies relative field operations in one native update. The
// filter carries every condition, so the decision and the write are a single
// document operation.
func (m *MongoStorage) fieldPatch(ctx context.Context, obj store.Object, patch store.Patch, status bool, options store.PatchOptions) error {
	// An in-process FieldPatch carries the caller's typed Go values. Applying
	// them directly lets the BSON registry pick the storage representation;
	// encoding the patch as JSON first would store dates and exact numbers as
	// strings. Wire-originated field patches, which only have JSON values, are
	// decoded and keep their JSON representation.
	if operations, ok := typedFieldPatch(patch); ok {
		if len(operations) == 0 {
			return errors.NewBadRequest("field patch has no operations")
		}
		return m.applyPatchOperations(ctx, obj, operations, false, status, options)
	}
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}
	operations, err := decodeFieldPatch(data)
	if err != nil {
		return err
	}
	return m.applyPatchOperations(ctx, obj, operations, false, status, options)
}

// typedFieldPatch returns the operations of an in-process field patch. Other
// patch implementations only expose their wire encoding.
func typedFieldPatch(patch store.Patch) ([]store.FieldOperation, bool) {
	switch typed := patch.(type) {
	case store.FieldPatch:
		return typed.Operations, true
	case *store.FieldPatch:
		if typed == nil {
			return nil, false
		}
		return typed.Operations, true
	default:
		return nil, false
	}
}

// jsonPatch applies the supported subset of RFC 6902: object-field add,
// replace and remove. test, copy, move and array element paths are unsupported.
// replace and remove use native set/unset semantics, so replace creates a
// missing field and remove is a no-op for a missing field.
func (m *MongoStorage) jsonPatch(ctx context.Context, obj store.Object, patch store.Patch, status bool, options store.PatchOptions) error {
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}
	fields, tests, err := decodeJSONPatch(data)
	if err != nil {
		return err
	}
	operations, err := jsonPatchOperations(fields, tests)
	if err != nil {
		return err
	}
	return m.applyPatchOperations(ctx, obj, operations, true, status, options)
}

func jsonPatchOperations(fields []patchField, tests []patchTest) ([]store.FieldOperation, error) {
	if len(tests) > 0 {
		return nil, errors.NewUnsupported("JSON patch test is not supported")
	}
	operations := make([]store.FieldOperation, 0, len(fields))
	for _, field := range fields {
		if len(field.FromPath) > 0 {
			return nil, errors.NewUnsupported("JSON patch copy and move are not supported")
		}
		path := field.Column
		if len(field.Path) > 0 {
			path += "." + strings.Join(field.Path, ".")
		}
		operation := store.FieldOperation{Op: store.FieldOpSet, Path: path, Value: field.Value}
		if field.Remove {
			operation.Op = store.FieldOpUnset
		}
		operations = append(operations, operation)
	}
	return operations, nil
}

func (m *MongoStorage) applyPatchOperations(ctx context.Context, obj store.Object, operations []store.FieldOperation, jsonPatch, status bool, options store.PatchOptions) error {
	if obj.GetID() == "" {
		return errors.NewBadRequest("id is required")
	}
	if err := validateSelectorRequirements(options.LabelRequirements, options.FieldRequirements); err != nil {
		return err
	}
	resource, err := m.core.schema.ResourceName(obj)
	if err != nil {
		return err
	}
	definition, err := m.core.schema.Resource(resource)
	if err != nil {
		return err
	}
	if err := m.validateFieldPatch(definition, operations, status); err != nil {
		if jsonPatch {
			return errors.NewUnsupported(err.Error())
		}
		return err
	}
	generationPaths := []string(nil)
	if !status {
		generationPaths = businessPatchPaths(operations)
	}
	return m.applyFieldOperations(ctx, obj, operations, generationPaths, !jsonPatch, options)
}

func businessPatchPaths(operations []store.FieldOperation) []string {
	paths := make([]string, 0, len(operations))
	seen := map[string]struct{}{}
	for _, operation := range operations {
		if !isBusinessPath(operation.Path) {
			continue
		}
		if _, exists := seen[operation.Path]; exists {
			continue
		}
		seen[operation.Path] = struct{}{}
		paths = append(paths, operation.Path)
	}
	return paths
}

func isBusinessPath(path string) bool {
	for _, field := range generationIgnoredFields {
		if fieldPathTouches(path, field) {
			return false
		}
	}
	return true
}

func (m *MongoStorage) applyFieldOperations(ctx context.Context, obj store.Object, operations []store.FieldOperation, generationPaths []string, indexed bool, options store.PatchOptions) error {
	return m.on(ctx, obj, false, func(ctx context.Context, col *mongo.Collection, filter bson.D) error {
		existsFilter := append(bson.D(nil), filter...)
		existsFilter = append(existsFilter, bson.E{Key: "id", Value: obj.GetID()})
		filter = append(filter, bson.E{Key: "id", Value: obj.GetID()})
		filter = ConditionsMatch(filter, options.LabelRequirements, options.FieldRequirements, "")
		if preconditions := options.Preconditions; preconditions != nil {
			if preconditions.UID != nil {
				filter = append(filter, bson.E{Key: "uid", Value: *preconditions.UID})
			}
			if preconditions.ResourceVersion != "" {
				filter = append(filter, bson.E{Key: "resourceVersion", Value: preconditions.ResourceVersion})
			}
		}
		update, err := buildFieldPatchUpdate(operations, generationPaths, indexed)
		if err != nil {
			return err
		}
		result := col.FindOneAndUpdate(ctx, filter, update,
			mongooptions.FindOneAndUpdate().SetReturnDocument(mongooptions.After))
		if err := result.Err(); err != nil {
			if err == mongo.ErrNoDocuments {
				if existsErr := col.FindOne(ctx, existsFilter).Err(); existsErr != nil {
					return WarpMongoError(existsErr, col, obj)
				}
				return errors.NewConflict(col.Name(), obj.GetID(), fmt.Errorf("write conditions did not match"))
			}
			return WarpMongoError(err, col, obj)
		}
		id := obj.GetID()
		store.ResetObject(obj)
		if err := result.Decode(obj); err != nil {
			return ConvetMongoError(err, col, id)
		}
		obj.SetResource(col.Name())
		obj.SetScopes(slices.Clone(m.scopes))
		return nil
	})
}

func (m *MongoStorage) requireStatusResource(obj store.Object) error {
	resource, err := m.core.schema.ResourceName(obj)
	if err != nil {
		return err
	}
	definition, err := m.core.schema.Resource(resource)
	if err != nil {
		return err
	}
	if !definition.StatusResource {
		return errors.NewUnsupported("resource has no status")
	}
	return nil
}

func (m *MongoStorage) validateFieldPatch(definition store.ResourceSchema, operations []store.FieldOperation, status bool) error {
	if status && !definition.StatusResource {
		return errors.NewUnsupported("resource has no status")
	}
	forbidden := append(serverOwnedUpdateFields, "generation", "finalizers")
	for _, operation := range operations {
		if operation.Op == store.FieldOpExpr && operation.Expr == nil {
			return errors.NewBadRequest("field patch expression is required")
		}
		if operation.Expr != nil {
			if err := operation.Expr.Validate(); err != nil {
				return err
			}
		}
		if status {
			if !fieldPathTouches(operation.Path, "status") {
				return errors.NewBadRequest("status patch may only modify status")
			}
		} else if fieldPathTouches(operation.Path, "status") {
			return errors.NewBadRequest("status must be patched through Status()")
		}
		for _, field := range forbidden {
			if fieldPathTouches(operation.Path, field) {
				return errors.NewBadRequest(fmt.Sprintf("field patch cannot modify %s", field))
			}
		}
	}
	return nil
}

// buildFieldPatchUpdate applies one operation per pipeline stage so
// overlapping paths observe the results of earlier operations. Business paths
// are saved before the operations and Generation advances only if one of them
// actually changed. The whole pipeline is one atomic update.
func buildFieldPatchUpdate(operations []store.FieldOperation, generationPaths []string, indexed bool) (mongo.Pipeline, error) {
	sentinel := primitive.NewObjectID()
	pipeline := mongo.Pipeline{}
	if len(generationPaths) > 0 {
		before := bson.D{}
		for index, field := range generationPaths {
			before = append(before, bson.E{
				Key:   fmt.Sprintf("g%d", index),
				Value: bson.D{{Key: "$ifNull", Value: bson.A{patchPathValue(field, indexed), sentinel}}},
			})
		}
		pipeline = append(pipeline, bson.D{{Key: "$set", Value: bson.D{{Key: "__store_generation", Value: before}}}})
	}
	for _, operation := range operations {
		path := operation.Path
		prefix, tail := indexedPatchPath(path, indexed)
		unset := operation.Op == store.FieldOpUnset
		var value any
		switch operation.Op {
		case store.FieldOpSet:
			value = bson.D{{Key: "$literal", Value: normalizeFieldPatchValue(operation.Value)}}
		case store.FieldOpUnset:
			if len(tail) == 0 {
				pipeline = append(pipeline, bson.D{{Key: "$unset", Value: path}})
				continue
			}
			value = "$$REMOVE"
		case store.FieldOpInc:
			value = bson.D{{Key: "$add", Value: bson.A{
				bson.D{{Key: "$ifNull", Value: bson.A{patchPathValue(path, indexed), int64(0)}}},
				normalizeFieldPatchValue(operation.Value),
			}}}
		case store.FieldOpExpr:
			if operation.Expr == nil {
				return nil, errors.NewBadRequest("field patch expression is required")
			}
			compiled, err := buildExpr(*operation.Expr)
			if err != nil {
				return nil, err
			}
			value = compiled
		default:
			return nil, errors.NewBadRequest(fmt.Sprintf("invalid field patch op: %s", operation.Op))
		}
		if len(tail) > 0 {
			value = updateIndexedPatchPath("$"+prefix, tail, value, unset)
		}
		pipeline = append(pipeline, bson.D{{Key: "$set", Value: bson.D{{Key: prefix, Value: value}}}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$set", Value: bson.D{
		{Key: "resourceVersion", Value: bson.D{{Key: "$toString", Value: bson.D{{Key: "$add", Value: bson.A{
			bson.D{{Key: "$toLong", Value: "$resourceVersion"}},
			int64(1),
		}}}}}},
	}}})
	if len(generationPaths) == 0 {
		return pipeline, nil
	}
	changes := bson.A{}
	for index, field := range generationPaths {
		changes = append(changes, bson.D{{Key: "$ne", Value: bson.A{
			bson.D{{Key: "$ifNull", Value: bson.A{patchPathValue(field, indexed), sentinel}}},
			"$__store_generation.g" + strconv.Itoa(index),
		}}})
	}
	pipeline = append(pipeline,
		bson.D{{Key: "$set", Value: bson.D{{Key: "generation", Value: bson.D{{Key: "$cond", Value: bson.A{
			bson.D{{Key: "$or", Value: changes}},
			bson.D{{Key: "$add", Value: bson.A{"$generation", int64(1)}}},
			"$generation",
		}}}}}}},
		bson.D{{Key: "$unset", Value: "__store_generation"}},
	)
	return pipeline, nil
}

// indexedPatchPath keeps the ordinary dotted prefix in native MongoDB syntax.
// From the first numeric segment onward, each step addresses one value.
func indexedPatchPath(path string, indexed bool) (string, []string) {
	if !indexed {
		return path, nil
	}
	offset := 0
	for field := range strings.SplitSeq(path, ".") {
		if _, ok := patchIndex(field); offset > 0 && ok {
			return path[:offset-1], strings.Split(path[offset:], ".")
		}
		offset += len(field) + 1
	}
	return path, nil
}

func patchIndex(field string) (int, bool) {
	if field == "" || field[0] < '0' || field[0] > '9' || (field[0] == '0' && len(field) > 1) {
		return 0, false
	}
	index, err := strconv.ParseUint(field, 10, 31)
	if err != nil {
		return 0, false
	}
	return int(index), true
}

func patchPathValue(path string, indexed bool) any {
	prefix, tail := indexedPatchPath(path, indexed)
	var value any = "$" + prefix
	for _, field := range tail {
		index, isIndex := patchIndex(field)
		if isIndex {
			value = bindPatchValue("parent", value, indexedPatchChild("$$parent", field, index))
			continue
		}
		value = patchDocumentField(value, field)
	}
	return value
}

func patchDocumentField(input any, field string) bson.D {
	const document = "$$document"
	return bindPatchValue("document", input, bson.D{{Key: "$cond", Value: bson.A{
		patchInputIsDocument(document),
		bson.D{{Key: "$getField", Value: bson.D{
			{Key: "field", Value: bson.D{{Key: "$literal", Value: field}}},
			{Key: "input", Value: document},
		}}},
		"$$REMOVE",
	}}})
}

func patchInputIsDocument(input string) bson.D {
	return bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$type", Value: input}}, "object"}}}
}

func indexedPatchChild(input string, field string, index int) bson.D {
	return bson.D{{Key: "$cond", Value: bson.A{
		bson.D{{Key: "$isArray", Value: input}},
		bson.D{{Key: "$arrayElemAt", Value: bson.A{input, index}}},
		patchDocumentField(input, field),
	}}}
}

// updateIndexedPatchPath rebuilds the ancestor values on the selected path.
// Numeric document keys still use document field semantics.
func updateIndexedPatchPath(input any, tail []string, value any, unset bool) any {
	if len(tail) == 0 {
		return value
	}
	const parent = "$$parent"
	field := tail[0]
	index, isIndex := patchIndex(field)
	var child any = patchDocumentField(parent, field)
	if isIndex {
		child = indexedPatchChild(parent, field, index)
	}
	patched := updateIndexedPatchPath(child, tail[1:], value, unset)

	var document any = parent
	if !unset {
		document = bson.D{{Key: "$ifNull", Value: bson.A{parent, bson.D{}}}}
	}
	setDocument := bson.D{{Key: "$setField", Value: bson.D{
		{Key: "field", Value: bson.D{{Key: "$literal", Value: field}}},
		{Key: "input", Value: document},
		{Key: "value", Value: "$$patched"},
	}}}
	if unset {
		setDocument = bson.D{{Key: "$cond", Value: bson.A{
			patchInputIsDocument(parent), setDocument, parent,
		}}}
	}
	if isIndex {
		var element any = "$$patched"
		if unset && len(tail) == 1 {
			element = nil
		}
		size := bson.D{{Key: "$size", Value: parent}}
		updated := bson.D{{Key: "$concatArrays", Value: bson.A{
			bson.D{{Key: "$slice", Value: bson.A{parent, index}}},
			bson.A{element},
			bson.D{{Key: "$slice", Value: bson.A{parent, index + 1, size}}},
		}}}
		isArray := bson.D{{Key: "$isArray", Value: parent}}
		result := bindPatchValue("patched", patched, bson.D{{Key: "$cond", Value: bson.A{isArray, updated, setDocument}}})
		hasTarget := bson.D{{Key: "$cond", Value: bson.A{
			isArray, bson.D{{Key: "$lt", Value: bson.A{index, size}}}, patchInputIsDocument(parent),
		}}}
		return bindPatchValue("parent", input, bson.D{{Key: "$cond", Value: bson.A{hasTarget, result, parent}}})
	}
	return bindPatchValue("parent", input, bindPatchValue("patched", patched, setDocument))
}

func bindPatchValue(name string, value, expression any) bson.D {
	return bson.D{{Key: "$let", Value: bson.D{
		{Key: "vars", Value: bson.D{{Key: name, Value: value}}},
		{Key: "in", Value: expression},
	}}}
}

func fieldPathTouches(path, field string) bool {
	return path == field || strings.HasPrefix(path, field+".") || strings.HasPrefix(field, path+".")
}

func normalizeFieldPatchValue(value any) any {
	switch typed := value.(type) {
	case json.Number:
		if integer, err := typed.Int64(); err == nil {
			return integer
		}
		if floating, err := typed.Float64(); err == nil {
			return floating
		}
		return typed.String()
	case []any:
		values := make([]any, len(typed))
		for index := range typed {
			values[index] = normalizeFieldPatchValue(typed[index])
		}
		return values
	case map[string]any:
		values := make(map[string]any, len(typed))
		for key, item := range typed {
			values[key] = normalizeFieldPatchValue(item)
		}
		return values
	default:
		return value
	}
}

// decodeFieldPatch decodes one field patch for the Mongo adapter.
func decodeFieldPatch(data []byte) ([]store.FieldOperation, error) {
	if !json.Valid(data) {
		return nil, errors.NewBadRequest("invalid field patch data")
	}
	var patch store.FieldPatch
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&patch); err != nil {
		return nil, errors.NewBadRequest("invalid field patch data")
	}
	if len(patch.Operations) == 0 {
		return nil, errors.NewBadRequest("field patch has no operations")
	}
	for _, operation := range patch.Operations {
		switch operation.Op {
		case store.FieldOpSet, store.FieldOpUnset:
		case store.FieldOpInc:
			if !fieldPatchNumber(operation.Value) {
				return nil, errors.NewBadRequest("inc value must be a number")
			}
		case store.FieldOpExpr:
			if operation.Expr == nil {
				return nil, errors.NewBadRequest("field patch expression is required")
			}
			if err := operation.Expr.Validate(); err != nil {
				return nil, err
			}
		default:
			return nil, errors.NewBadRequest(fmt.Sprintf("invalid field patch op: %s", operation.Op))
		}
		if operation.Path == "" {
			return nil, errors.NewBadRequest("field patch path is required")
		}
	}
	return patch.Operations, nil
}

func fieldPatchNumber(value any) bool {
	switch value.(type) {
	case json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return true
	default:
		return false
	}
}

func applyMergePatchFields(target store.Object, fields []patchField) error {
	values, err := store.ObjectToMap(target)
	if err != nil {
		return err
	}
	for _, field := range fields {
		path := append([]string{field.Column}, field.Path...)
		if field.Remove {
			deletePatchPath(values, path)
			continue
		}
		setPatchPath(values, path, field.Value)
	}
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}
	store.ResetObject(target)
	if err := json.Unmarshal(data, target); err != nil {
		return errors.NewBadRequest(err.Error())
	}
	return nil
}

func setPatchPath(object map[string]any, path []string, value any) {
	current := object
	for _, segment := range path[:len(path)-1] {
		child, ok := current[segment].(map[string]any)
		if !ok {
			child = map[string]any{}
			current[segment] = child
		}
		current = child
	}
	current[path[len(path)-1]] = value
}

func deletePatchPath(object map[string]any, path []string) {
	current := object
	for _, segment := range path[:len(path)-1] {
		child, ok := current[segment].(map[string]any)
		if !ok {
			return
		}
		current = child
	}
	delete(current, path[len(path)-1])
}

// decodeMergePatch returns the field edits and the patch's resourceVersion
// condition. A merge patch merges into its document paths, keeping the keys it
// does not mention.
func decodeMergePatch(data []byte) ([]patchField, string, error) {
	fields, err := decodeMergePatchFields(data)
	if err != nil {
		return nil, "", err
	}
	filtered := make([]patchField, 0, len(fields))
	version := ""
	for _, field := range fields {
		if field.Column == "resourceVersion" && len(field.Path) == 0 {
			value, ok := field.Value.(string)
			if !ok {
				return nil, "", errors.NewBadRequest("resourceVersion must be a string")
			}
			version = value
			continue
		}
		filtered = append(filtered, field)
	}
	return filtered, version, nil
}

// decodeMergePatchFields decodes an RFC 7386 merge patch. A nested object merges
// into its document path, an array or scalar replaces its value, and null
// removes it.
func decodeMergePatchFields(data []byte) ([]patchField, error) {
	var merged map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&merged); err != nil {
		return nil, errors.NewBadRequest("invalid merge patch data")
	}
	fields := make([]patchField, 0, len(merged))
	for _, name := range sortedMapKeys(merged) {
		decodeMergePatchField([]string{name}, merged[name], &fields)
	}
	return fields, nil
}

func decodeMergePatchField(path []string, value any, fields *[]patchField) {
	if object, ok := value.(map[string]any); ok && len(object) > 0 {
		for _, name := range sortedMapKeys(object) {
			decodeMergePatchField(append(slices.Clone(path), name), object[name], fields)
		}
		return
	}
	field := patchField{Column: path[0], Path: path[1:], Value: value}
	if value == nil {
		field.Remove = true
	}
	*fields = append(*fields, field)
}

// decodeJSONPatch decodes an RFC 6902 JSON Patch into field edits and tests.
func decodeJSONPatch(data []byte) ([]patchField, []patchTest, error) {
	var operations []map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&operations); err != nil {
		return nil, nil, errors.NewBadRequest("invalid JSON patch data")
	}
	fields := make([]patchField, 0, len(operations))
	tests := make([]patchTest, 0, len(operations))
	for _, operation := range operations {
		op, _ := operation["op"].(string)
		rawpath, ok := operation["path"].(string)
		if !ok || rawpath == "" {
			return nil, nil, errors.NewBadRequest("patch operation has no path")
		}
		path, err := store.JSONPointerPath(rawpath)
		if err != nil {
			return nil, nil, err
		}
		if op == "test" {
			value, exists := operation["value"]
			if !exists {
				return nil, nil, errors.NewBadRequest("test operation has no value")
			}
			tests = append(tests, patchTest{Path: path, Value: value})
			continue
		}
		switch op {
		case "add", "replace":
			fields = append(fields, patchField{Column: path[0], Path: path[1:], Value: operation["value"]})
		case "remove":
			fields = append(fields, patchField{Column: path[0], Path: path[1:], Remove: true})
		case "copy", "move":
			rawfrom, ok := operation["from"].(string)
			if !ok || rawfrom == "" {
				return nil, nil, errors.NewBadRequest("patch operation has no from")
			}
			from, err := store.JSONPointerPath(rawfrom)
			if err != nil {
				return nil, nil, err
			}
			fields = append(fields, patchField{Column: path[0], Path: path[1:], FromPath: from})
			if op == "move" {
				fields = append(fields, patchField{Column: from[0], Path: from[1:], Remove: true})
			}
		default:
			return nil, nil, errors.NewBadRequest(fmt.Sprintf("invalid patch op: %s", op))
		}
	}
	return fields, tests, nil
}

// sortedMapKeys returns map keys in a stable order.
func sortedMapKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
