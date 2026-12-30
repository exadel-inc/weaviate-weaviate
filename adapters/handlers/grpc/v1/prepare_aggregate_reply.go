//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package v1

import (
	"fmt"
	"strings"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type AggregateReplier struct {
	authorizedGetDataTypeOfProp func(string) (string, error)
	// principal drives the defense-in-depth strip on Reference.PointingTo —
	// the only ref-shaped field the replier emits — so a stray qualified
	// beacon doesn't leak the caller's "<ns>:" through aggregation. nil =
	// no strip (NS-disabled / unauth contexts).
	principal *models.Principal
	// requested holds the aggregators asked for per property; the text and
	// boolean results carry every value, so it filters them down. nil, or a
	// property missing from it, means no filtering.
	requested map[string]map[string]bool
}

func NewAggregateReplier(principal *models.Principal, authorizedGetClass classGetterWithAuthzFunc, params *aggregation.Params) *AggregateReplier {
	var requested map[string]map[string]bool
	if params != nil {
		requested = make(map[string]map[string]bool, len(params.Properties))
		for _, prop := range params.Properties {
			aggs := make(map[string]bool, len(prop.Aggregators))
			for _, agg := range prop.Aggregators {
				aggs[agg.Type] = true
			}
			requested[string(prop.Name)] = aggs
		}
	}
	return &AggregateReplier{
		principal: principal,
		requested: requested,
		authorizedGetDataTypeOfProp: func(propName string) (string, error) {
			class, err := authorizedGetClass(string(params.ClassName))
			if err != nil {
				return "", fmt.Errorf("get class: %w", err)
			}
			schemaProp, err := schema.GetPropertyByName(class, propName)
			if err != nil {
				return "", fmt.Errorf("get property by name: %w", err)
			}
			return string(schema.DataType(schemaProp.DataType[0])), nil
		},
	}
}

func (r *AggregateReplier) Aggregate(res interface{}, isGroupby bool) (*pb.AggregateReply, error) {
	var groups []*pb.AggregateReply_Group

	if res != nil {
		result, ok := res.(*aggregation.Result)
		if !ok {
			return nil, fmt.Errorf("unexpected aggregate result type: %T", res)
		}

		if !isGroupby {
			if len(result.Groups) == 0 {
				return &pb.AggregateReply{}, fmt.Errorf("no groups found in aggregate result")
			}
			group := result.Groups[0]
			count := int64(group.Count)
			aggregations, err := r.parseAggregatedProperties(group.Properties)
			if err != nil {
				return nil, fmt.Errorf("aggregations: %w", err)
			}
			return &pb.AggregateReply{Result: &pb.AggregateReply_SingleResult{SingleResult: &pb.AggregateReply_Single{
				ObjectsCount: &count,
				Aggregations: aggregations,
			}}}, nil
		}

		if len(result.Groups) > 0 {
			groups = make([]*pb.AggregateReply_Group, len(result.Groups))
			// All groups share one group-by property; resolve ref-ness once.
			var groupByIsRef bool
			if gb := result.Groups[0].GroupedBy; gb != nil {
				groupByIsRef = r.groupByIsRef(gb.Path)
			}
			for i := range result.Groups {
				count := int64(result.Groups[i].Count)
				aggregations, err := r.parseAggregatedProperties(result.Groups[i].Properties)
				if err != nil {
					return nil, fmt.Errorf("aggregations: %w", err)
				}
				groupedBy, err := r.parseAggregateGroupedBy(result.Groups[i].GroupedBy, groupByIsRef)
				if err != nil {
					return nil, fmt.Errorf("groupedBy: %w", err)
				}
				groups[i] = &pb.AggregateReply_Group{
					ObjectsCount: &count,
					Aggregations: aggregations,
					GroupedBy:    groupedBy,
				}
			}
			return &pb.AggregateReply{Result: &pb.AggregateReply_GroupedResults{GroupedResults: &pb.AggregateReply_Grouped{Groups: groups}}}, nil
		}
	}
	return &pb.AggregateReply{}, nil
}

// groupByIsRef reports whether the group-by property is a cross-reference
// (its buckets are beacon URIs, not user text). Keyed on the schema, not the
// value's type: remote-shard buckets arrive as plain strings after the
// shard→coordinator JSON round-trip collapses strfmt.URI, so a type check
// would miss them.
func (r *AggregateReplier) groupByIsRef(path []string) bool {
	if r.authorizedGetDataTypeOfProp == nil || len(path) == 0 {
		return false
	}
	dataType, err := r.authorizedGetDataTypeOfProp(path[len(path)-1])
	if err != nil {
		return false
	}
	return schema.IsRefDataType([]string{dataType})
}

const beaconScheme = "weaviate://"

// groupedByText builds a text bucket. For a ref beacon it strips the caller's
// own "<ns>:" from the embedded class (foreign prefixes stay). The scheme
// guard matters: crossref.Parse ignores the scheme and Ref.String() rewrites
// to weaviate:// dropping any query/fragment, so without it a non-beacon
// "/Class/<uuid>" URI would be mangled. Defense in depth — writes already
// store beacons short.
func (r *AggregateReplier) groupedByText(path []string, val string, isRef bool) *pb.AggregateReply_Group_GroupedBy {
	if isRef && strings.HasPrefix(val, beaconScheme) {
		if ref, err := crossref.Parse(val); err == nil {
			ref.Class = namespacing.StripOwnNamespace(r.principal, ref.Class)
			val = ref.String()
		}
	}
	return &pb.AggregateReply_Group_GroupedBy{
		Path:  path,
		Value: &pb.AggregateReply_Group_GroupedBy_Text{Text: val},
	}
}

func (r *AggregateReplier) parseAggregateGroupedBy(in *aggregation.GroupedBy, isRef bool) (*pb.AggregateReply_Group_GroupedBy, error) {
	if in != nil {
		switch val := in.Value.(type) {
		case string:
			return r.groupedByText(in.Path, val, isRef), nil
		case strfmt.URI:
			// Defensive: the grouper emits beacons as plain string; this only
			// catches a stray named type so it can't fall through to the 500.
			return r.groupedByText(in.Path, string(val), isRef), nil
		case bool:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Boolean{Boolean: val},
			}, nil
		case float64:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Number{Number: val},
			}, nil
		case int64:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Int{Int: val},
			}, nil
		case []string:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Texts{Texts: &pb.TextArray{Values: val}},
			}, nil
		case []bool:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Booleans{Booleans: &pb.BooleanArray{Values: val}},
			}, nil
		case []float64:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Numbers{Numbers: &pb.NumberArray{Values: val}},
			}, nil
		case []int64:
			return &pb.AggregateReply_Group_GroupedBy{
				Path:  in.Path,
				Value: &pb.AggregateReply_Group_GroupedBy_Ints{Ints: &pb.IntArray{Values: val}},
			}, nil
		default:
			return nil, fmt.Errorf("unrecognized grouped by value type: %T", in.Value)
		}
	}
	return nil, nil
}

func (r *AggregateReplier) parseAggregatedProperties(in map[string]aggregation.Property) (*pb.AggregateReply_Aggregations, error) {
	var aggregations *pb.AggregateReply_Aggregations
	if len(in) > 0 {
		propertyAggregations := []*pb.AggregateReply_Aggregations_Aggregation{}
		for name, property := range in {
			aggregationResult, err := r.parseAggregationResult(name, property)
			if err != nil {
				return nil, fmt.Errorf("parse aggregation property: %w", err)
			}
			propertyAggregations = append(propertyAggregations, aggregationResult)
		}
		aggregations = &pb.AggregateReply_Aggregations{
			Aggregations: propertyAggregations,
		}
	}
	return aggregations, nil
}

func (r *AggregateReplier) parseAggregationResult(propertyName string, property aggregation.Property) (*pb.AggregateReply_Aggregations_Aggregation, error) {
	switch property.Type {
	case aggregation.PropertyTypeNumerical:
		dataType, err := r.authorizedGetDataTypeOfProp(propertyName)
		if err != nil {
			return nil, fmt.Errorf("get data type of property: %w", err)
		}
		switch dataType {
		case "int", "int[]":
			integerAggregation, err := parseIntegerAggregation(property.SchemaType, property.NumericalAggregations)
			if err != nil {
				return nil, fmt.Errorf("parse integer aggregation: %w", err)
			}
			return &pb.AggregateReply_Aggregations_Aggregation{
				Property:    propertyName,
				Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Int{Int: integerAggregation},
			}, nil
		default:
			numericalAggregation, err := parseNumericalAggregation(property.SchemaType, property.NumericalAggregations)
			if err != nil {
				return nil, fmt.Errorf("parse numerical aggregation: %w", err)
			}
			return &pb.AggregateReply_Aggregations_Aggregation{
				Property:    propertyName,
				Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Number_{Number: numericalAggregation},
			}, nil
		}
	case aggregation.PropertyTypeText:
		textAggregation := parseTextAggregation(property.SchemaType, property.TextAggregation, r.isRequested(propertyName))
		return &pb.AggregateReply_Aggregations_Aggregation{
			Property:    propertyName,
			Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Text_{Text: textAggregation},
		}, nil
	case aggregation.PropertyTypeBoolean:
		booleanAggregation := parseBooleanAggregation(property.SchemaType, property.BooleanAggregation, r.isRequested(propertyName))
		return &pb.AggregateReply_Aggregations_Aggregation{
			Property:    propertyName,
			Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Boolean_{Boolean: booleanAggregation},
		}, nil
	case aggregation.PropertyTypeDate:
		dateAggregation, err := parseDateAggregation(property.SchemaType, property.DateAggregations)
		if err != nil {
			return nil, fmt.Errorf("parse date aggregation: %w", err)
		}
		return &pb.AggregateReply_Aggregations_Aggregation{
			Property:    propertyName,
			Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Date_{Date: dateAggregation},
		}, nil
	case aggregation.PropertyTypeReference:
		referenceAggregation := r.parseReferenceAggregation(property.SchemaType, property.ReferenceAggregation)
		return &pb.AggregateReply_Aggregations_Aggregation{
			Property:    propertyName,
			Aggregation: &pb.AggregateReply_Aggregations_Aggregation_Reference_{Reference: referenceAggregation},
		}, nil
	default:
		return nil, fmt.Errorf("unknown property type: %s", property.Type)
	}
}

func parseNumericalAggregation(schemaType string, in map[string]interface{}) (*pb.AggregateReply_Aggregations_Aggregation_Number, error) {
	var number *pb.AggregateReply_Aggregations_Aggregation_Number
	if len(in) > 0 {
		number = &pb.AggregateReply_Aggregations_Aggregation_Number{}
		number.Type = &schemaType
		for name, value := range in {
			switch val := value.(type) {
			case float64:
				switch name {
				case aggregation.CountAggregator.String():
					number.Count = ptInt64(val)
				case aggregation.MeanAggregator.String():
					number.Mean = &val
				case aggregation.MedianAggregator.String():
					number.Median = &val
				case aggregation.ModeAggregator.String():
					number.Mode = &val
				case aggregation.MaximumAggregator.String():
					number.Maximum = &val
				case aggregation.MinimumAggregator.String():
					number.Minimum = &val
				case aggregation.SumAggregator.String():
					number.Sum = &val
				default:
					return nil, fmt.Errorf("unknown numerical value aggregation type: %s", name)
				}
			default:
				return nil, fmt.Errorf("unknown numerical value type: %T", value)
			}
		}
	}
	return number, nil
}

func parseIntegerAggregation(schemaType string, in map[string]interface{}) (*pb.AggregateReply_Aggregations_Aggregation_Integer, error) {
	var number *pb.AggregateReply_Aggregations_Aggregation_Integer
	if len(in) > 0 {
		number = &pb.AggregateReply_Aggregations_Aggregation_Integer{}
		number.Type = &schemaType
		for name, value := range in {
			switch val := value.(type) {
			case float64:
				switch name {
				case aggregation.CountAggregator.String():
					number.Count = ptInt64(val)
				case aggregation.MeanAggregator.String():
					number.Mean = &val
				case aggregation.MedianAggregator.String():
					number.Median = &val
				case aggregation.ModeAggregator.String():
					number.Mode = ptInt64(val)
				case aggregation.MaximumAggregator.String():
					number.Maximum = ptInt64(val)
				case aggregation.MinimumAggregator.String():
					number.Minimum = ptInt64(val)
				case aggregation.SumAggregator.String():
					number.Sum = ptInt64(val)
				default:
					return nil, fmt.Errorf("unknown integer value aggregation type: %s", name)
				}
			default:
				return nil, fmt.Errorf("unknown integer value type: %T", value)
			}
		}
	}
	return number, nil
}

// isRequested returns a predicate reporting whether an aggregator was asked
// for on the given property.
func (r *AggregateReplier) isRequested(propertyName string) func(aggregation.Aggregator) bool {
	aggs, ok := r.requested[propertyName]
	return func(agg aggregation.Aggregator) bool {
		return !ok || aggs[agg.Type]
	}
}

func parseTextAggregation(schemaType string, in aggregation.Text, requested func(aggregation.Aggregator) bool) *pb.AggregateReply_Aggregations_Aggregation_Text {
	out := &pb.AggregateReply_Aggregations_Aggregation_Text{Type: &schemaType}
	if requested(aggregation.CountAggregator) {
		out.Count = ptInt64(in.Count)
	}
	if len(in.Items) > 0 && requested(aggregation.NewTopOccurrencesAggregator(nil)) {
		items := make([]*pb.AggregateReply_Aggregations_Aggregation_Text_TopOccurrences_TopOccurrence, len(in.Items))
		for i := range in.Items {
			items[i] = &pb.AggregateReply_Aggregations_Aggregation_Text_TopOccurrences_TopOccurrence{
				Value:  in.Items[i].Value,
				Occurs: int64(in.Items[i].Occurs),
			}
		}
		out.TopOccurences = &pb.AggregateReply_Aggregations_Aggregation_Text_TopOccurrences{Items: items}
	}
	return out
}

func parseBooleanAggregation(schemaType string, in aggregation.Boolean, requested func(aggregation.Aggregator) bool) *pb.AggregateReply_Aggregations_Aggregation_Boolean {
	out := &pb.AggregateReply_Aggregations_Aggregation_Boolean{Type: &schemaType}
	if requested(aggregation.CountAggregator) {
		out.Count = ptInt64(in.Count)
	}
	if requested(aggregation.TotalTrueAggregator) {
		out.TotalTrue = ptInt64(in.TotalTrue)
	}
	if requested(aggregation.TotalFalseAggregator) {
		out.TotalFalse = ptInt64(in.TotalFalse)
	}
	if requested(aggregation.PercentageTrueAggregator) {
		out.PercentageTrue = &in.PercentageTrue
	}
	if requested(aggregation.PercentageFalseAggregator) {
		out.PercentageFalse = &in.PercentageFalse
	}
	return out
}

func parseDateAggregation(schemaType string, in map[string]interface{}) (*pb.AggregateReply_Aggregations_Aggregation_Date, error) {
	var date *pb.AggregateReply_Aggregations_Aggregation_Date
	if len(in) > 0 {
		date = &pb.AggregateReply_Aggregations_Aggregation_Date{}
		date.Type = &schemaType
		for name, value := range in {
			switch val := value.(type) {
			case int64:
				if name == aggregation.CountAggregator.String() {
					date.Count = &val
				}
			case string:
				switch name {
				case aggregation.MedianAggregator.String():
					date.Median = &val
				case aggregation.ModeAggregator.String():
					date.Mode = &val
				case aggregation.MaximumAggregator.String():
					date.Maximum = &val
				case aggregation.MinimumAggregator.String():
					date.Minimum = &val
				default:
					return nil, fmt.Errorf("unknown date value aggregation type: %s", name)
				}
			default:
				return nil, fmt.Errorf("unknown date value type: %T", value)
			}
		}
	}
	return date, nil
}

// parseReferenceAggregation builds the gRPC reference aggregation reply.
// PointingTo is populated two ways: stored beacons (already short via
// write-path normalization) or bare property.DataType entries (qualified
// on NS clusters — the real leak vector). StripPointingTo handles both.
func (r *AggregateReplier) parseReferenceAggregation(schemaType string, in aggregation.Reference) *pb.AggregateReply_Aggregations_Aggregation_Reference {
	return &pb.AggregateReply_Aggregations_Aggregation_Reference{
		Type:       &schemaType,
		PointingTo: namespacing.StripPointingTo(r.principal, in.PointingTo),
	}
}

func ptInt64[T int | float64](in T) *int64 {
	out := int64(in)
	return &out
}
