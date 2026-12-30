// Copyright © 2026 Pathway

//! Parsing of date-time strings with a format given in the schema, as
//! configured by `pw.column_definition(format=...)`.
//!
//! The format uses `strptime` directives. A string that this module accepts is
//! read as the same date and time as `datetime.strptime` reads it with the same
//! format; strings and formats whose meaning is not settled are rejected
//! instead of being guessed. To keep this property, the string is matched by
//! the same regular expression `datetime.strptime` builds (restricted to ASCII
//! digits), and the matched fields are resolved by the same rules.

use std::collections::HashSet;

use chrono::{Datelike, Days, NaiveDate, NaiveDateTime, NaiveTime, Weekday};
use regex::Regex;

use super::error::{DataError, DataResult};
use super::time::DateTime as _;
use super::{DateTimeNaive, DateTimeUtc, Type, Value};

/// Lowercase weekday names, Monday first, as `datetime` numbers weekdays.
const WEEKDAYS: [&str; 7] = [
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
];
const WEEKDAYS_ABBREVIATED: [&str; 7] = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
const MONTHS: [&str; 12] = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
];
const MONTHS_ABBREVIATED: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const AM_PM: [&str; 2] = ["am", "pm"];

const SUPPORTED_DIRECTIVES: &str =
    "%a %A %b %B %d %f %G %H %I %j %m %M %p %S %u %U %V %w %W %y %Y %z %%";

/// Whitespace as Python's `str.isspace` sees it: the Unicode whitespace and
/// the information separators U+001C..U+001F.
fn is_whitespace(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// A run of whitespace in the format matches a nonempty run of whitespace.
const WHITESPACE_PATTERN: &str = "[\\s\\x1C-\\x1F]+";

/// The pattern matching one directive. These are the patterns of
/// `datetime.strptime`, with `[0-9]` in place of `\d`.
fn directive_pattern(directive: char) -> Option<String> {
    let pattern = match directive {
        'd' => "(?P<d>3[0-1]|[1-2][0-9]|0[1-9]|[1-9]| [1-9])",
        'f' => "(?P<f>[0-9]{1,6})",
        'H' => "(?P<H>2[0-3]|[0-1][0-9]|[0-9])",
        'I' => "(?P<I>1[0-2]|0[1-9]|[1-9])",
        'G' => "(?P<G>[0-9][0-9][0-9][0-9])",
        'j' => {
            "(?P<j>36[0-6]|3[0-5][0-9]|[1-2][0-9][0-9]|0[1-9][0-9]|00[1-9]|[1-9][0-9]|0[1-9]|[1-9])"
        }
        'm' => "(?P<m>1[0-2]|0[1-9]|[1-9])",
        'M' => "(?P<M>[0-5][0-9]|[0-9])",
        'S' => "(?P<S>6[0-1]|[0-5][0-9]|[0-9])",
        'U' => "(?P<U>5[0-3]|[0-4][0-9]|[0-9])",
        'W' => "(?P<W>5[0-3]|[0-4][0-9]|[0-9])",
        'w' => "(?P<w>[0-6])",
        'u' => "(?P<u>[1-7])",
        'V' => "(?P<V>5[0-3]|0[1-9]|[1-4][0-9]|[0-9])",
        'y' => "(?P<y>[0-9][0-9])",
        'Y' => "(?P<Y>[0-9][0-9][0-9][0-9])",
        'z' => "(?P<z>[+-][0-9][0-9]:?[0-5][0-9](:?[0-5][0-9](\\.[0-9]{1,6})?)?|(?-i:Z))",
        'A' => return Some(names_pattern('A', &WEEKDAYS)),
        'a' => return Some(names_pattern('a', &WEEKDAYS_ABBREVIATED)),
        'B' => return Some(names_pattern('B', &MONTHS)),
        'b' => return Some(names_pattern('b', &MONTHS_ABBREVIATED)),
        'p' => return Some(names_pattern('p', &AM_PM)),
        '%' => "%",
        _ => return None,
    };
    Some(pattern.to_string())
}

/// An alternative of names, longest first, so that a name is never cut short
/// by a shorter one that is its prefix.
fn names_pattern(directive: char, names: &[&str]) -> String {
    let mut sorted = names.to_vec();
    // A stable sort keeps the original order among names of equal length.
    sorted.sort_by_key(|name| std::cmp::Reverse(name.len()));
    let alternatives: Vec<_> = sorted.iter().map(|name| regex::escape(name)).collect();
    format!("(?P<{directive}>{})", alternatives.join("|"))
}

/// What a directive tells about the date and time. A format gives each of
/// these at most once.
fn directive_field(directive: char) -> Option<&'static str> {
    match directive {
        'Y' | 'y' => Some("year"),
        'G' => Some("ISO 8601 year"),
        'm' | 'b' | 'B' => Some("month"),
        'd' => Some("day of the month"),
        'j' => Some("day of the year"),
        'U' | 'W' => Some("week of the year"),
        'V' => Some("ISO 8601 week"),
        'a' | 'A' | 'w' | 'u' => Some("day of the week"),
        'H' | 'I' => Some("hour"),
        'p' => Some("AM/PM marker"),
        'M' => Some("minute"),
        'S' => Some("second"),
        'f' => Some("fraction of a second"),
        'z' => Some("UTC offset"),
        _ => None,
    }
}

/// A validated date-time format for parsing strings into `DateTimeNaive` (when
/// it has no `%z`) or `DateTimeUtc` (when it has one).
#[derive(Clone, Debug)]
pub struct DateTimeFormat {
    format: String,
    regex: Regex,
    has_utc_offset: bool,
}

impl DateTimeFormat {
    pub fn new(format: &str) -> Result<Self, String> {
        let mut pattern = String::from("^(?i:");
        let mut directives: Vec<char> = Vec::new();
        let mut chars = format.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '%' {
                let Some(directive) = chars.next() else {
                    return Err(format!("format {format:?} ends with a stray '%'"));
                };
                let directive_pattern = directive_pattern(directive).ok_or_else(|| {
                    format!(
                        "format {format:?} uses '%{directive}', which is not supported; \
                         the supported directives are {SUPPORTED_DIRECTIVES}"
                    )
                })?;
                pattern.push_str(&directive_pattern);
                if directive != '%' {
                    directives.push(directive);
                }
            } else if is_whitespace(c) {
                while chars.peek().is_some_and(|c| is_whitespace(*c)) {
                    chars.next();
                }
                pattern.push_str(WHITESPACE_PATTERN);
            } else {
                let mut buffer = [0; 4];
                pattern.push_str(&regex::escape(c.encode_utf8(&mut buffer)));
            }
        }
        pattern.push(')');
        Self::validate_directives(format, &directives)?;
        let regex = Regex::new(&pattern)
            .unwrap_or_else(|e| panic!("pattern {pattern:?} built for {format:?} is invalid: {e}"));
        Ok(Self {
            format: format.to_string(),
            regex,
            has_utc_offset: directives.contains(&'z'),
        })
    }

    /// Rejects formats in which a field is given twice, or whose fields do
    /// not determine the date in one way.
    fn validate_directives(format: &str, directives: &[char]) -> Result<(), String> {
        let mut seen: Vec<(char, &str)> = Vec::new();
        for &directive in directives {
            let field = directive_field(directive).expect("every directive has a field");
            if let Some((previous, _)) = seen.iter().find(|(_, seen_field)| *seen_field == field) {
                let directive_name = if *previous == directive {
                    format!("'%{directive}' more than once")
                } else {
                    format!("both '%{previous}' and '%{directive}'")
                };
                return Err(format!(
                    "format {format:?} uses {directive_name}; each part of the date and time \
                     can be given only once"
                ));
            }
            seen.push((directive, field));
        }
        let present: HashSet<char> = directives.iter().copied().collect();
        let has = |options: &str| options.chars().find(|c| present.contains(c));
        let has_weekday = has("aAwu").is_some();
        if let Some(iso) = has("GV") {
            if !(present.contains(&'G') && present.contains(&'V') && has_weekday) {
                return Err(format!(
                    "format {format:?} uses '%{iso}'; the ISO 8601 directives '%G' and '%V' \
                     must be used together and with a day of the week ('%a', '%A', '%w' or '%u')"
                ));
            }
            if let Some(other) = has("YymbBdjUW") {
                return Err(format!(
                    "format {format:?} uses '%{other}' together with the ISO 8601 directives \
                     '%G' and '%V'; a date is given either by '%G', '%V' and a day of the week, \
                     or by the other directives"
                ));
            }
        }
        if let Some(week) = has("UW") {
            if !has_weekday {
                return Err(format!(
                    "format {format:?} uses '%{week}' without a day of the week; \
                     '%{week}' must be used with '%a', '%A', '%w' or '%u'"
                ));
            }
        }
        if let Some(day_source) = has("jUW") {
            if let Some(other) = has("mbBd") {
                return Err(format!(
                    "format {format:?} uses both '%{day_source}' and '%{other}'; a date is given \
                     either by the month and the day of the month, by the day of the year, \
                     or by the week and the day of the week"
                ));
            }
        }
        if present.contains(&'d') && has("Yy").is_none() {
            return Err(format!(
                "format {format:?} uses '%d' without a year; the date is ambiguous without \
                 a year, add '%Y' or '%y'"
            ));
        }
        Ok(())
    }

    /// Checks that values of `type_` can be parsed with this format.
    pub fn check_type(&self, type_: &Type) -> Result<(), String> {
        match (type_.unoptionalize(), self.has_utc_offset) {
            (Type::DateTimeNaive, false) | (Type::DateTimeUtc, true) => Ok(()),
            (Type::DateTimeNaive, true) => Err(format!(
                "format {:?} has a UTC offset ('%z'), so it describes a DateTimeUtc value, \
                 but the column is of type DateTimeNaive",
                self.format
            )),
            (Type::DateTimeUtc, false) => Err(format!(
                "format {:?} has no UTC offset ('%z'), so the time zone of the values \
                 is unknown; add '%z' to the format or declare the column as DateTimeNaive",
                self.format
            )),
            (other, _) => Err(format!(
                "a format can only be given for DateTimeNaive and DateTimeUtc columns, \
                 but the column is of type {other}"
            )),
        }
    }

    /// Parses `value` into a value of `type_`, which must have passed
    /// [`Self::check_type`].
    pub fn parse_value(&self, value: &str, type_: &Type) -> DataResult<Value> {
        let (local, offset_ns) = self.parse(value)?;
        let local: DateTimeNaive = local.try_into()?;
        match type_.unoptionalize() {
            Type::DateTimeNaive => Ok(Value::DateTimeNaive(local)),
            Type::DateTimeUtc => {
                let offset_ns = offset_ns.expect("check_type ensures that the format has '%z'");
                let timestamp = local.timestamp().checked_sub(offset_ns).ok_or_else(|| {
                    DataError::ParseError(format!(
                        "date {value:?} is out of the representable range"
                    ))
                })?;
                Ok(Value::DateTimeUtc(DateTimeUtc::new(timestamp)))
            }
            other => panic!("check_type does not accept {other}"),
        }
    }

    /// Parses `value` into the local date and time and, if the format has
    /// `%z`, the UTC offset in nanoseconds.
    fn parse(&self, value: &str) -> DataResult<(NaiveDateTime, Option<i64>)> {
        let captures = self.regex.captures(value).ok_or_else(|| {
            DataError::ParseError(format!(
                "date {value:?} does not match format {:?}",
                self.format
            ))
        })?;
        let matched = captures.get(0).expect("group 0 is always present");
        if matched.end() != value.len() {
            return Err(DataError::ParseError(format!(
                "date {value:?} does not match format {:?}: unexpected {:?} at the end",
                self.format,
                &value[matched.end()..]
            )));
        }
        let fields = MatchedFields {
            captures,
            value,
            format: &self.format,
        };
        let date = fields.date()?;
        let time = fields.time()?;
        let offset_ns = fields
            .field("z")
            .map(parse_utc_offset_ns)
            .transpose()
            .map_err(|reason| fields.invalid(&reason))?;
        Ok((date.and_time(time), offset_ns))
    }
}

/// The fields of a string matched by a format, resolved into a date and a time
/// by the rules of `datetime.strptime`.
struct MatchedFields<'a> {
    captures: regex::Captures<'a>,
    value: &'a str,
    format: &'a str,
}

impl MatchedFields<'_> {
    fn invalid(&self, reason: &str) -> DataError {
        DataError::ParseError(format!(
            "date {:?} matches format {:?}, but {reason}",
            self.value, self.format
        ))
    }

    fn field(&self, name: &str) -> Option<&str> {
        self.captures.name(name).map(|m| m.as_str())
    }

    fn number(&self, name: &str) -> Option<u32> {
        self.field(name).map(|digits| {
            digits
                .trim_start()
                .parse()
                .expect("the pattern only matches ASCII digits")
        })
    }

    /// The position of the matched name in `names`.
    fn name_index(&self, name: &str, names: &[&str]) -> DataResult<Option<u32>> {
        let Some(found) = self.field(name) else {
            return Ok(None);
        };
        let lowercase = found.to_lowercase();
        let index = names
            .iter()
            .position(|candidate| *candidate == lowercase)
            .ok_or_else(|| self.invalid(&format!("{found:?} is not a known name")))?;
        Ok(Some(u32::try_from(index).expect("name lists are short")))
    }

    /// The day of the week, Monday being 0 as in `datetime.date.weekday()`.
    fn weekday(&self) -> DataResult<Option<u32>> {
        if let Some(weekday) = self.number("w") {
            Ok(Some((weekday + 6) % 7))
        } else if let Some(weekday) = self.number("u") {
            Ok(Some(weekday - 1))
        } else {
            Ok(self
                .name_index("a", &WEEKDAYS_ABBREVIATED)?
                .or(self.name_index("A", &WEEKDAYS)?))
        }
    }

    fn date(&self) -> DataResult<NaiveDate> {
        let weekday = self.weekday()?;
        let date = if let (Some(iso_year), Some(iso_week), Some(weekday)) =
            (self.number("G"), self.number("V"), weekday)
        {
            let iso_weekday =
                Weekday::try_from(u8::try_from(weekday).unwrap()).expect("weekday is in 0..7");
            NaiveDate::from_isoywd_opt(i32::try_from(iso_year).unwrap(), iso_week, iso_weekday)
                .filter(|date| date.year() >= 1)
                .ok_or_else(|| self.invalid("there is no such ISO 8601 week"))?
        } else {
            let year: i32 = match (self.number("Y"), self.number("y")) {
                (Some(year), _) => year.try_into().expect("four digits fit in i32"),
                (None, Some(year)) if year <= 68 => 2000 + i32::try_from(year).unwrap(),
                (None, Some(year)) => 1900 + i32::try_from(year).unwrap(),
                (None, None) => 1900,
            };
            let day_of_year = if let Some(day_of_year) = self.number("j") {
                Some(i64::from(day_of_year))
            } else if let (Some(week), Some(weekday)) =
                (self.number("U").or(self.number("W")), weekday)
            {
                Some(day_of_year_from_week(
                    year,
                    week,
                    weekday,
                    self.field("W").is_some(),
                )?)
            } else {
                None
            };
            if let Some(day_of_year) = day_of_year {
                let first_day = NaiveDate::from_ymd_opt(year, 1, 1)
                    .filter(|_| year >= 1)
                    .ok_or_else(|| self.invalid("the year must be at least 1"))?;
                add_days(first_day, day_of_year - 1)
                    .ok_or_else(|| self.invalid("the date is out of the representable range"))?
            } else {
                let month = self
                    .number("m")
                    .or(self
                        .name_index("b", &MONTHS_ABBREVIATED)?
                        .map(|index| index + 1))
                    .or(self.name_index("B", &MONTHS)?.map(|index| index + 1))
                    .unwrap_or(1);
                let day = self.number("d").unwrap_or(1);
                NaiveDate::from_ymd_opt(year, month, day)
                    .filter(|_| year >= 1)
                    .ok_or_else(|| self.invalid("there is no such date"))?
            }
        };
        if !(1..=9999).contains(&date.year()) {
            return Err(self.invalid("the date is out of the representable range"));
        }
        Ok(date)
    }

    fn time(&self) -> DataResult<NaiveTime> {
        let hour = if let Some(hour) = self.number("H") {
            hour
        } else if let Some(hour) = self.number("I") {
            // Without '%p' the hour is before noon.
            let pm = self
                .field("p")
                .is_some_and(|marker| marker.eq_ignore_ascii_case("pm"));
            match (hour, pm) {
                (12, false) => 0,
                (12, true) => 12,
                (hour, false) => hour,
                (hour, true) => hour + 12,
            }
        } else {
            0
        };
        let minute = self.number("M").unwrap_or(0);
        let second = self.number("S").unwrap_or(0);
        if second > 59 {
            return Err(self.invalid("the second must be in 0..59"));
        }
        let microsecond = self.field("f").map_or(0, |digits| {
            format!("{digits:0<6}")
                .parse::<u32>()
                .expect("at most six ASCII digits")
        });
        Ok(
            NaiveTime::from_hms_micro_opt(hour, minute, second, microsecond)
                .expect("all parts of the time are in range"),
        )
    }
}

/// The day of the year (1 is January 1st, values outside of the year are
/// allowed) given by the week of the year (`%U`, weeks starting on Sunday, or
/// `%W`, weeks starting on Monday) and the day of the week (0 is Monday).
fn day_of_year_from_week(
    year: i32,
    week: u32,
    weekday: u32,
    weeks_start_on_monday: bool,
) -> DataResult<i64> {
    let first_day = NaiveDate::from_ymd_opt(year, 1, 1)
        .filter(|_| year >= 1)
        .ok_or_else(|| DataError::ParseError(format!("year {year} is out of range")))?;
    let mut first_weekday = i64::from(first_day.weekday().num_days_from_monday());
    let mut weekday = i64::from(weekday);
    if !weeks_start_on_monday {
        first_weekday = (first_weekday + 1) % 7;
        weekday = (weekday + 1) % 7;
    }
    let week = i64::from(week);
    if week == 0 {
        Ok(1 + weekday - first_weekday)
    } else {
        let week_0_length = (7 - first_weekday) % 7;
        Ok(1 + week_0_length + 7 * (week - 1) + weekday)
    }
}

fn add_days(date: NaiveDate, days: i64) -> Option<NaiveDate> {
    if days >= 0 {
        date.checked_add_days(Days::new(days.unsigned_abs()))
    } else {
        date.checked_sub_days(Days::new(days.unsigned_abs()))
    }
}

/// Parses a `%z` match, `Z` or `±HH[:]MM[[:]SS[.ffffff]]`, into nanoseconds.
fn parse_utc_offset_ns(offset: &str) -> Result<i64, String> {
    if offset == "Z" {
        return Ok(0);
    }
    let (sign, mut rest) = offset.split_at(1);
    // With a colon after the hours, the seconds must be preceded by a colon too.
    let without_colons;
    if rest.as_bytes()[2] == b':' {
        let (hours, minutes_and_rest) = (&rest[..2], &rest[3..]);
        let mut normalized = format!("{hours}{minutes_and_rest}");
        if normalized.len() > 4 {
            if normalized.as_bytes()[4] != b':' {
                return Err(format!("UTC offset {offset:?} uses ':' inconsistently"));
            }
            normalized.remove(4);
        }
        without_colons = normalized;
        rest = &without_colons;
    }
    let number = |digits: &str| -> Result<i64, String> {
        digits
            .parse()
            .map_err(|_| format!("UTC offset {offset:?} uses ':' inconsistently"))
    };
    let hours = number(&rest[..2])?;
    let minutes = number(&rest[2..4])?;
    let seconds = if rest.len() > 4 {
        number(&rest[4..6])?
    } else {
        0
    };
    let microseconds = if rest.len() > 7 {
        number(&format!("{:0<6}", &rest[7..]))?
    } else {
        0
    };
    let total_us = ((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + microseconds;
    if total_us >= 24 * 60 * 60 * 1_000_000 {
        return Err(format!("UTC offset {offset:?} is not less than 24 hours"));
    }
    let sign = if sign == "-" { -1 } else { 1 };
    Ok(sign * total_us * 1000)
}
