/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"fmt"
	"math"
	"time"
)

// Date is a POF calendar day with a one-based month. It has no time zone.
type Date struct {
	Year, Month, Day int32
}

// TimeZone describes how a time's zone was written. A zero offset and an
// explicit UTC marker have different POF representations.
type TimeZone byte

const (
	ZoneNone TimeZone = iota // wall time without a zone
	ZoneUTC
	ZoneOffset
)

// Time is a POF wall clock with nanosecond precision. For ZoneOffset,
// OffsetHour is signed (-23..23) and OffsetMinute is unsigned (0..59).
// For other zones both offset fields must be zero.
type Time struct {
	Hour, Minute, Second, Nanosecond int32
	Zone                             TimeZone
	OffsetHour, OffsetMinute         int32
}

// Timestamp is a POF date-time. Its fields preserve the original zone
// representation without consulting the machine's local time zone.
type Timestamp struct {
	Date Date
	Time Time
}

// TimestampFromTime converts an instant to a UTC Timestamp.
func TimestampFromTime(t time.Time) (Timestamp, error) {
	t = t.UTC()
	y, m, d := t.Date()
	if y < math.MinInt32 || y > math.MaxInt32 {
		return Timestamp{}, fmt.Errorf("%w: timestamp year", errInvalid)
	}
	return Timestamp{Date{int32(y), int32(m), int32(d)}, Time{
		Hour: int32(t.Hour()), Minute: int32(t.Minute()), Second: int32(t.Second()), Nanosecond: int32(t.Nanosecond()), Zone: ZoneUTC,
	}}, nil
}

func (d Date) valid() bool {
	days := [...]int32{0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	if d.Year%4 == 0 && (d.Year%100 != 0 || d.Year%400 == 0) {
		days[2]++
	}
	return d.Month >= 1 && d.Month <= 12 && d.Day >= 1 && d.Day <= days[d.Month]
}

func (t Time) valid() bool {
	if t.Hour < 0 || t.Hour > 23 || t.Minute < 0 || t.Minute > 59 ||
		t.Second < 0 || t.Second > 60 || t.Nanosecond < 0 || t.Nanosecond >= 1e9 ||
		(t.Second == 60 && t.Nanosecond != 0) {
		return false
	}
	if t.Zone == ZoneOffset {
		return t.OffsetHour >= -23 && t.OffsetHour <= 23 && t.OffsetMinute >= 0 && t.OffsetMinute <= 59
	}
	return (t.Zone == ZoneNone || t.Zone == ZoneUTC) && t.OffsetHour == 0 && t.OffsetMinute == 0
}

func (w *writer) date(d Date) error {
	if !d.valid() {
		return fmt.Errorf("%w: invalid POF date", errInvalid)
	}
	w.packed(int64(d.Year))
	w.packed(int64(d.Month))
	w.packed(int64(d.Day))
	return nil
}

func (w *writer) time(t Time) error {
	if !t.valid() {
		return fmt.Errorf("%w: invalid POF time", errInvalid)
	}
	w.packed(int64(t.Hour))
	w.packed(int64(t.Minute))
	w.packed(int64(t.Second))
	// Java writes whole milliseconds as positive numbers and otherwise
	// stores the negated nanosecond count.
	if t.Nanosecond%1e6 == 0 {
		w.packed(int64(t.Nanosecond / 1e6))
	} else {
		w.packed(-int64(t.Nanosecond))
	}
	w.data = append(w.data, byte(t.Zone))
	if t.Zone == ZoneOffset {
		w.packed(int64(t.OffsetHour))
		w.packed(int64(t.OffsetMinute))
	}
	return nil
}

func (r *reader) readParts(parts ...*int32) error {
	for _, part := range parts {
		v, err := r.int32()
		if err != nil {
			return err
		}
		*part = v
	}
	return nil
}

func (r *reader) date() (Date, error) {
	var d Date
	if err := r.readParts(&d.Year, &d.Month, &d.Day); err != nil {
		return Date{}, err
	}
	if !d.valid() {
		return Date{}, errInvalid
	}
	return d, nil
}

func (r *reader) time() (Time, error) {
	var t Time
	var fraction int32
	if err := r.readParts(&t.Hour, &t.Minute, &t.Second, &fraction); err != nil {
		return Time{}, err
	}
	if fraction < -999999999 || fraction > 999 {
		return Time{}, errInvalid
	}
	if fraction < 0 {
		t.Nanosecond = -fraction
	} else {
		t.Nanosecond = fraction * 1e6
	}
	zone, err := r.take(1)
	if err != nil {
		return Time{}, err
	}
	t.Zone = TimeZone(zone[0])
	if t.Zone == ZoneOffset {
		if err := r.readParts(&t.OffsetHour, &t.OffsetMinute); err != nil {
			return Time{}, err
		}
	}
	if !t.valid() {
		return Time{}, errInvalid
	}
	return t, nil
}

// YearMonthInterval is a Java RawYearMonthInterval. With zero years,
// Months must be in [-11, 11].
type YearMonthInterval struct{ Years, Months int32 }

// TimeInterval is a Java RawTimeInterval. Only the first nonzero part
// can be negative. Nanoseconds is the raw duration component.
type TimeInterval struct{ Hours, Minutes, Seconds, Nanoseconds int32 }

// DayTimeInterval is a Java RawDayTimeInterval. With nonzero Days all
// remaining components must be nonnegative.
type DayTimeInterval struct{ Days, Hours, Minutes, Seconds, Nanoseconds int32 }

func (v YearMonthInterval) valid() bool {
	return v.Years != 0 || (v.Months >= -11 && v.Months <= 11)
}

func (v TimeInterval) valid(days int32) bool {
	if days == 0 {
		for _, p := range []*int32{&v.Hours, &v.Minutes, &v.Seconds, &v.Nanoseconds} {
			if *p != 0 {
				if *p < 0 {
					*p = -*p
				}
				break
			}
		}
	}
	return (Time{Hour: v.Hours, Minute: v.Minutes, Second: v.Seconds, Nanosecond: v.Nanoseconds}).valid()
}

func (w *writer) interval(tag int32, days int32, v TimeInterval) error {
	if !v.valid(days) {
		return errInvalid
	}
	w.packed(int64(tag))
	if tag == tDayTimeInterval {
		w.packed(int64(days))
	}
	w.packed(int64(v.Hours))
	w.packed(int64(v.Minutes))
	w.packed(int64(v.Seconds))
	w.packed(int64(v.Nanoseconds))
	return nil
}

func (r *reader) interval(tag int32) (any, error) {
	if tag == tYearMonthInterval {
		var v YearMonthInterval
		if err := r.readParts(&v.Years, &v.Months); err != nil {
			return nil, err
		}
		if !v.valid() {
			return nil, errInvalid
		}
		return v, nil
	}
	var days int32
	if tag == tDayTimeInterval {
		if err := r.readParts(&days); err != nil {
			return nil, err
		}
	}
	var v TimeInterval
	if err := r.readParts(&v.Hours, &v.Minutes, &v.Seconds, &v.Nanoseconds); err != nil {
		return nil, err
	}
	if !v.valid(days) {
		return nil, errInvalid
	}
	if tag == tDayTimeInterval {
		return DayTimeInterval{days, v.Hours, v.Minutes, v.Seconds, v.Nanoseconds}, nil
	}
	return v, nil
}
