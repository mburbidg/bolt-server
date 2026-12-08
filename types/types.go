package types

import (
	"errors"
	"fmt"
	"time"

	"github.com/mburbidg/bolt-server/packstream"
)

// Structure tags for Bolt data types
const (
	TagNode                byte = 'N' // 0x4E
	TagRelationship        byte = 'R' // 0x52
	TagUnboundRelationship byte = 'r' // 0x72
	TagPath                byte = 'P' // 0x50
	TagPoint2D             byte = 'X' // 0x58
	TagPoint3D             byte = 'Y' // 0x59
	TagDate                byte = 'D' // 0x44
	TagTime                byte = 'T' // 0x54
	TagLocalTime           byte = 't' // 0x74
	TagDateTime            byte = 'I' // 0x49
	TagDateTimeZoneID      byte = 'f' // 0x66
	TagLocalDateTime       byte = 'd' // 0x64
	TagDuration            byte = 'E' // 0x45
)

// Node represents a graph node in Bolt 5+.
type Node struct {
	ID        int64
	Labels    []string
	Props     map[string]any
	ElementID string
}

func (n Node) ToStructure() packstream.Structure {
	labels := make([]any, len(n.Labels))
	for i, l := range n.Labels {
		labels[i] = l
	}
	props := n.Props
	if props == nil {
		props = make(map[string]any)
	}
	return packstream.Structure{
		Tag: TagNode,
		Fields: []any{
			n.ID,
			labels,
			props,
			n.ElementID,
		},
	}
}

// Relationship represents a directed graph relationship in Bolt 5+.
type Relationship struct {
	ID                 int64
	StartNodeID        int64
	EndNodeID          int64
	Type               string
	Props              map[string]any
	ElementID          string
	StartNodeElementID string
	EndNodeElementID   string
}

func (r Relationship) ToStructure() packstream.Structure {
	props := r.Props
	if props == nil {
		props = make(map[string]any)
	}
	return packstream.Structure{
		Tag: TagRelationship,
		Fields: []any{
			r.ID,
			r.StartNodeID,
			r.EndNodeID,
			r.Type,
			props,
			r.ElementID,
			r.StartNodeElementID,
			r.EndNodeElementID,
		},
	}
}

// UnboundRelationship represents a relationship without start and end nodes.
type UnboundRelationship struct {
	ID        int64
	Type      string
	Props     map[string]any
	ElementID string
}

func (ur UnboundRelationship) ToStructure() packstream.Structure {
	props := ur.Props
	if props == nil {
		props = make(map[string]any)
	}
	return packstream.Structure{
		Tag: TagUnboundRelationship,
		Fields: []any{
			ur.ID,
			ur.Type,
			props,
			ur.ElementID,
		},
	}
}

// Path represents a directed sequence of alternating nodes and relationships.
type Path struct {
	Nodes    []Node
	Rels     []UnboundRelationship
	Sequence []int64
}

func (p Path) ToStructure() packstream.Structure {
	nodeStructs := make([]any, len(p.Nodes))
	for i, n := range p.Nodes {
		nodeStructs[i] = n.ToStructure()
	}
	relStructs := make([]any, len(p.Rels))
	for i, r := range p.Rels {
		relStructs[i] = r.ToStructure()
	}
	seq := make([]any, len(p.Sequence))
	for i, s := range p.Sequence {
		seq[i] = s
	}
	return packstream.Structure{
		Tag: TagPath,
		Fields: []any{
			nodeStructs,
			relStructs,
			seq,
		},
	}
}

// Point2D represents a 2-dimensional point in a coordinate reference system.
type Point2D struct {
	SRID int64
	X    float64
	Y    float64
}

func (p Point2D) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagPoint2D,
		Fields: []any{p.SRID, p.X, p.Y},
	}
}

// Point3D represents a 3-dimensional point in a coordinate reference system.
type Point3D struct {
	SRID int64
	X    float64
	Y    float64
	Z    float64
}

func (p Point3D) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagPoint3D,
		Fields: []any{p.SRID, p.X, p.Y, p.Z},
	}
}

// Date represents a calendar date (days since Unix epoch).
type Date struct {
	Days int64
}

func (d Date) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagDate,
		Fields: []any{d.Days},
	}
}

// Time represents a time of day with UTC offset.
type Time struct {
	Nanoseconds     int64
	TZOffsetSeconds int64
}

func (t Time) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagTime,
		Fields: []any{t.Nanoseconds, t.TZOffsetSeconds},
	}
}

// LocalTime represents a time of day without timezone.
type LocalTime struct {
	Nanoseconds int64
}

func (lt LocalTime) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagLocalTime,
		Fields: []any{lt.Nanoseconds},
	}
}

// DateTime represents a point in time with UTC offset.
type DateTime struct {
	Seconds         int64
	Nanoseconds     int64
	TZOffsetSeconds int64
}

func (dt DateTime) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagDateTime,
		Fields: []any{dt.Seconds, dt.Nanoseconds, dt.TZOffsetSeconds},
	}
}

func DateTimeFromTime(t time.Time) DateTime {
	_, offset := t.Zone()
	return DateTime{
		Seconds:         t.Unix(),
		Nanoseconds:     int64(t.Nanosecond()),
		TZOffsetSeconds: int64(offset),
	}
}

// DateTimeZoneID represents a point in time with a timezone name/ID.
type DateTimeZoneID struct {
	Seconds     int64
	Nanoseconds int64
	TZID        string
}

func (dtz DateTimeZoneID) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagDateTimeZoneID,
		Fields: []any{dtz.Seconds, dtz.Nanoseconds, dtz.TZID},
	}
}

// LocalDateTime represents a point in time without timezone.
type LocalDateTime struct {
	Seconds     int64
	Nanoseconds int64
}

func (ldt LocalDateTime) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagLocalDateTime,
		Fields: []any{ldt.Seconds, ldt.Nanoseconds},
	}
}

// Duration represents an elapsed duration of time.
type Duration struct {
	Months      int64
	Days        int64
	Seconds     int64
	Nanoseconds int64
}

func (d Duration) ToStructure() packstream.Structure {
	return packstream.Structure{
		Tag:    TagDuration,
		Fields: []any{d.Months, d.Days, d.Seconds, d.Nanoseconds},
	}
}

// PackValue converts high-level Go/Bolt types into PackStream primitives/structures.
func PackValue(val any) (any, error) {
	if val == nil {
		return nil, nil
	}
	switch v := val.(type) {
	case Node:
		return v.ToStructure(), nil
	case *Node:
		if v == nil {
			return nil, nil
		}
		return v.ToStructure(), nil
	case Relationship:
		return v.ToStructure(), nil
	case *Relationship:
		if v == nil {
			return nil, nil
		}
		return v.ToStructure(), nil
	case UnboundRelationship:
		return v.ToStructure(), nil
	case *UnboundRelationship:
		if v == nil {
			return nil, nil
		}
		return v.ToStructure(), nil
	case Path:
		return v.ToStructure(), nil
	case *Path:
		if v == nil {
			return nil, nil
		}
		return v.ToStructure(), nil
	case Point2D:
		return v.ToStructure(), nil
	case Point3D:
		return v.ToStructure(), nil
	case Date:
		return v.ToStructure(), nil
	case Time:
		return v.ToStructure(), nil
	case LocalTime:
		return v.ToStructure(), nil
	case DateTime:
		return v.ToStructure(), nil
	case DateTimeZoneID:
		return v.ToStructure(), nil
	case LocalDateTime:
		return v.ToStructure(), nil
	case Duration:
		return v.ToStructure(), nil
	case time.Time:
		return DateTimeFromTime(v).ToStructure(), nil
	case []any:
		res := make([]any, len(v))
		for i, elem := range v {
			packed, err := PackValue(elem)
			if err != nil {
				return nil, err
			}
			res[i] = packed
		}
		return res, nil
	case map[string]any:
		res := make(map[string]any, len(v))
		for k, elem := range v {
			packed, err := PackValue(elem)
			if err != nil {
				return nil, err
			}
			res[k] = packed
		}
		return res, nil
	default:
		return v, nil
	}
}

// UnpackStructure converts a PackStream Structure into its corresponding typed Go struct if recognized.
func UnpackStructure(st packstream.Structure) (any, error) {
	switch st.Tag {
	case TagNode:
		if len(st.Fields) < 4 {
			return nil, fmt.Errorf("node structure requires 4 fields, got %d", len(st.Fields))
		}
		id, _ := st.Fields[0].(int64)
		var labels []string
		if rawLabels, ok := st.Fields[1].([]any); ok {
			labels = make([]string, len(rawLabels))
			for i, l := range rawLabels {
				if s, ok := l.(string); ok {
					labels[i] = s
				}
			}
		}
		props, _ := st.Fields[2].(map[string]any)
		elemID, _ := st.Fields[3].(string)
		return Node{ID: id, Labels: labels, Props: props, ElementID: elemID}, nil

	case TagRelationship:
		if len(st.Fields) < 8 {
			return nil, fmt.Errorf("relationship structure requires 8 fields, got %d", len(st.Fields))
		}
		id, _ := st.Fields[0].(int64)
		startID, _ := st.Fields[1].(int64)
		endID, _ := st.Fields[2].(int64)
		relType, _ := st.Fields[3].(string)
		props, _ := st.Fields[4].(map[string]any)
		elemID, _ := st.Fields[5].(string)
		startElemID, _ := st.Fields[6].(string)
		endElemID, _ := st.Fields[7].(string)
		return Relationship{
			ID:                 id,
			StartNodeID:        startID,
			EndNodeID:          endID,
			Type:               relType,
			Props:              props,
			ElementID:          elemID,
			StartNodeElementID: startElemID,
			EndNodeElementID:   endElemID,
		}, nil

	case TagPoint2D:
		if len(st.Fields) < 3 {
			return nil, errors.New("point2D requires 3 fields")
		}
		srid, _ := st.Fields[0].(int64)
		x, _ := st.Fields[1].(float64)
		y, _ := st.Fields[2].(float64)
		return Point2D{SRID: srid, X: x, Y: y}, nil

	case TagPoint3D:
		if len(st.Fields) < 4 {
			return nil, errors.New("point3D requires 4 fields")
		}
		srid, _ := st.Fields[0].(int64)
		x, _ := st.Fields[1].(float64)
		y, _ := st.Fields[2].(float64)
		z, _ := st.Fields[3].(float64)
		return Point3D{SRID: srid, X: x, Y: y, Z: z}, nil

	case TagDate:
		if len(st.Fields) < 1 {
			return nil, errors.New("date requires 1 field")
		}
		days, _ := st.Fields[0].(int64)
		return Date{Days: days}, nil

	case TagDateTime:
		if len(st.Fields) < 3 {
			return nil, errors.New("datetime requires 3 fields")
		}
		sec, _ := st.Fields[0].(int64)
		nsec, _ := st.Fields[1].(int64)
		tzOffset, _ := st.Fields[2].(int64)
		return DateTime{Seconds: sec, Nanoseconds: nsec, TZOffsetSeconds: tzOffset}, nil

	default:
		return st, nil
	}
}
