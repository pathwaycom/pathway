// Copyright © 2026 Pathway

use std::ops::{Add, Div, Mul, Neg, Rem, Sub};
use std::str::FromStr;

use chrono::offset::FixedOffset;
use chrono::{self, DurationRound, LocalResult, TimeZone};
use chrono::{Datelike, Timelike};
use chrono_tz::Tz;
use num_integer::Integer;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display};

use super::error::{DataError, DataResult};
use super::{Error, Result};

#[allow(clippy::module_name_repetitions)]
pub trait DateTime {
    fn timestamp(&self) -> i64;

    fn as_chrono_datetime(&self) -> chrono::NaiveDateTime {
        let timestamp = self.timestamp();
        let (mut secs, mut nanos) = (timestamp / 1_000_000_000, timestamp % 1_000_000_000);
        if nanos < 0 {
            secs -= 1;
            nanos += 1_000_000_000;
        }
        chrono::DateTime::from_timestamp(secs, u32::try_from(nanos).unwrap())
            .unwrap()
            .naive_utc()
    }

    fn nanosecond(&self) -> i64 {
        self.as_chrono_datetime().nanosecond().into()
    }

    fn microsecond(&self) -> i64 {
        (self.as_chrono_datetime().nanosecond() / 1_000).into()
    }

    fn millisecond(&self) -> i64 {
        (self.as_chrono_datetime().nanosecond() / 1_000_000).into()
    }

    fn second(&self) -> i64 {
        self.as_chrono_datetime().second().into()
    }

    fn timestamp_microseconds(&self) -> i64 {
        self.timestamp() / 1_000
    }

    fn timestamp_milliseconds(&self) -> i64 {
        self.timestamp() / 1_000_000
    }

    fn timestamp_seconds(&self) -> i64 {
        self.timestamp() / 1_000_000_000
    }

    fn minute(&self) -> i64 {
        self.as_chrono_datetime().minute().into()
    }

    fn hour(&self) -> i64 {
        self.as_chrono_datetime().hour().into()
    }

    fn day(&self) -> i64 {
        self.as_chrono_datetime().day().into()
    }

    fn month(&self) -> i64 {
        self.as_chrono_datetime().month().into()
    }

    fn year(&self) -> i64 {
        self.as_chrono_datetime().year().into()
    }

    #[allow(clippy::cast_precision_loss)]
    fn timestamp_in_unit(&self, unit: &str) -> Result<f64, Error> {
        let mult = get_unit_multiplier(unit)?;
        Ok(self.timestamp() as f64 / mult as f64)
    }

    fn strftime(&self, format: &str) -> String;

    fn get_rounded_timestamp(&self, duration: Duration) -> i64 {
        self.as_chrono_datetime()
            .duration_round(duration.as_chrono_duration())
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap()
    }

    fn get_truncated_timestamp(&self, duration: Duration) -> i64 {
        self.as_chrono_datetime()
            .duration_trunc(duration.as_chrono_duration())
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap()
    }

    fn sanitize_format_string(format: &str) -> DataResult<String> {
        let format = format.replace(".%f", "%.f");
        if format.matches("%f").count() == format.matches("%%f").count() {
            Ok(format)
        } else {
            Err(DataError::ParseError(format!(
                "cannot use format {format:?}: using \"%f\" without the leading dot is not supported"
            )))
        }
    }

    fn weekday(&self) -> i64 {
        self.as_chrono_datetime()
            .weekday()
            .num_days_from_monday()
            .into()
    }
}

fn get_unit_multiplier(unit: &str) -> DataResult<i64> {
    match unit {
        "W" => Ok(7 * 24 * 60 * 60 * 1_000 * 1_000 * 1_000),
        "D" | "days" | "day" => Ok(24 * 60 * 60 * 1_000 * 1_000 * 1_000),
        "h" | "hr" | "hour" | "hours" => Ok(60 * 60 * 1_000 * 1_000 * 1_000),
        "m" | "min" | "minute" | "minutes" => Ok(60 * 1_000 * 1_000 * 1_000),
        "s" | "sec" | "second" | "seconds" => Ok(1_000 * 1_000 * 1_000),
        "ms" | "milli" | "millis" | "millisecond" | "milliseconds" => Ok(1_000 * 1_000),
        "us" | "micro" | "micros" | "microsecond" | "microseconds" => Ok(1_000),
        "ns" | "nano" | "nanos" | "nanosecond" | "nanoseconds" => Ok(1),
        _ => Err(DataError::ValueError(format!(
            "unit has to be a valid time unit but is {unit:?}"
        ))),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DateTimeNaive {
    timestamp: i64,
}

impl DateTimeNaive {
    pub fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }

    pub fn strptime(date_string: &str, format: &str) -> DataResult<Self> {
        let format = Self::sanitize_format_string(format)?;
        if let Ok(datetime) = chrono::NaiveDateTime::parse_from_str(date_string, &format) {
            datetime.try_into()
        } else if let Ok(date) = chrono::NaiveDate::parse_from_str(date_string, &format) {
            let datetime = date.and_hms_opt(0, 0, 0).unwrap();
            datetime.try_into()
        } else if let Ok(time) = chrono::NaiveTime::parse_from_str(date_string, &format) {
            let datetime = chrono::NaiveDate::from_ymd_opt(1900, 1, 1)
                .unwrap()
                .and_time(time);
            datetime.try_into()
        } else {
            Err(DataError::ParseError(format!(
                "cannot parse date {date_string:?} using format {format:?}"
            )))
        }
    }

    pub fn to_utc_from_timezone(self, timezone: &str) -> DataResult<DateTimeUtc> {
        let naive_local = self.as_chrono_datetime();
        to_utc_from_timezone::<FixedOffset>(naive_local, timezone)
            .or_else(|_err| to_utc_from_timezone::<Tz>(naive_local, timezone))
    }

    #[must_use]
    pub fn round(self, duration: Duration) -> DateTimeNaive {
        Self::new(self.get_rounded_timestamp(duration))
    }

    #[must_use]
    pub fn truncate(self, duration: Duration) -> DateTimeNaive {
        Self::new(self.get_truncated_timestamp(duration))
    }

    pub fn from_timestamp(timestamp: i64, unit: &str) -> Result<Self> {
        let mult = get_unit_multiplier(unit)?;
        Ok(Self::new(mult * timestamp))
    }

    #[allow(clippy::cast_precision_loss)]
    #[allow(clippy::cast_possible_truncation)]
    pub fn from_timestamp_f64(timestamp: f64, unit: &str) -> Result<Self> {
        let mult = get_unit_multiplier(unit)? as f64;
        Ok(Self::new((mult * timestamp) as i64))
    }
}

impl TryFrom<chrono::NaiveDateTime> for DateTimeNaive {
    type Error = DataError;

    fn try_from(value: chrono::NaiveDateTime) -> DataResult<Self> {
        value
            .and_utc()
            .timestamp_nanos_opt()
            .map(|timestamp| Self { timestamp })
            .ok_or(DataError::ParseError(
                "datetime out of representable nanosecond range".to_string(),
            ))
    }
}

impl DateTime for DateTimeNaive {
    fn timestamp(&self) -> i64 {
        self.timestamp
    }

    fn strftime(&self, format: &str) -> String {
        self.as_chrono_datetime().format(format).to_string()
    }
}

impl Sub for DateTimeNaive {
    type Output = Duration;

    fn sub(self, other: Self) -> Self::Output {
        Duration {
            duration: self.timestamp - other.timestamp,
        }
    }
}

impl Add<Duration> for DateTimeNaive {
    type Output = Self;

    fn add(self, other: Duration) -> Self::Output {
        DateTimeNaive {
            timestamp: self.timestamp + other.duration,
        }
    }
}

impl Sub<Duration> for DateTimeNaive {
    type Output = Self;

    fn sub(self, other: Duration) -> Self::Output {
        DateTimeNaive {
            timestamp: self.timestamp - other.duration,
        }
    }
}

impl Display for DateTimeNaive {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        write!(fmt, "{}", self.strftime("%Y-%m-%dT%H:%M:%S%.9f"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DateTimeUtc {
    timestamp: i64,
}

impl DateTimeUtc {
    pub fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }

    pub fn strptime(date_string: &str, format: &str) -> DataResult<Self> {
        let format = Self::sanitize_format_string(format)?;
        // Chrono's `%z` accepts numeric offsets such as `+00:00`, but not
        // the ISO 8601 / RFC 3339 `Z` suffix denoting UTC. Normalize it to
        // the equivalent numeric offset so `...T00:00:00Z` parses like
        // `...T00:00:00+00:00`.
        let normalized;
        let date_string = if format.contains("%z")
            && (date_string.ends_with('Z') || date_string.ends_with('z'))
        {
            normalized = format!("{}+00:00", &date_string[..date_string.len() - 1]);
            &normalized
        } else {
            date_string
        };
        match chrono::DateTime::parse_from_str(date_string, &format) {
            Ok(datetime) => datetime.try_into(),
            Err(e) => Err(DataError::ParseError(format!(
                "cannot parse date {date_string:?} using format {format:?}: {e}"
            ))),
        }
    }

    pub fn to_naive_in_timezone(self, timezone: &str) -> DataResult<DateTimeNaive> {
        let naive_utc = self.as_chrono_datetime();
        to_naive_in_timezone::<FixedOffset>(naive_utc, timezone)
            .or_else(|_err| to_naive_in_timezone::<Tz>(naive_utc, timezone))
    }

    #[must_use]
    pub fn round(self, duration: Duration) -> DateTimeUtc {
        Self::new(self.get_rounded_timestamp(duration))
    }

    #[must_use]
    pub fn truncate(self, duration: Duration) -> DateTimeUtc {
        Self::new(self.get_truncated_timestamp(duration))
    }

    pub fn from_timestamp(timestamp: i64, unit: &str) -> Result<Self> {
        let mult = get_unit_multiplier(unit)?;
        Ok(Self::new(mult * timestamp))
    }
}

impl<Tz: chrono::TimeZone> TryFrom<chrono::DateTime<Tz>> for DateTimeUtc {
    type Error = DataError;

    fn try_from(value: chrono::DateTime<Tz>) -> DataResult<Self> {
        value
            .timestamp_nanos_opt()
            .map(|timestamp| Self { timestamp })
            .ok_or(DataError::ParseError(
                "datetime out of representable nanosecond range".to_string(),
            ))
    }
}

impl DateTime for DateTimeUtc {
    fn timestamp(&self) -> i64 {
        self.timestamp
    }

    fn strftime(&self, format: &str) -> String {
        chrono::Utc
            .timestamp_nanos(self.timestamp)
            .format(format)
            .to_string()
    }
}

impl Sub for DateTimeUtc {
    type Output = Duration;

    fn sub(self, other: Self) -> Self::Output {
        Duration {
            duration: self.timestamp - other.timestamp,
        }
    }
}

impl Add<Duration> for DateTimeUtc {
    type Output = Self;

    fn add(self, other: Duration) -> Self::Output {
        DateTimeUtc {
            timestamp: self.timestamp + other.duration,
        }
    }
}

impl Sub<Duration> for DateTimeUtc {
    type Output = Self;

    fn sub(self, other: Duration) -> Self::Output {
        DateTimeUtc {
            timestamp: self.timestamp - other.duration,
        }
    }
}

impl Display for DateTimeUtc {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        write!(fmt, "{}", self.strftime("%Y-%m-%dT%H:%M:%S%.9f%z"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Duration {
    duration: i64,
}

impl Duration {
    pub fn new(duration: i64) -> Self {
        Self { duration }
    }

    pub fn is_zero(self) -> bool {
        self.duration == 0
    }

    pub fn new_with_unit(duration: i64, unit: &str) -> DataResult<Self> {
        Ok(Self {
            duration: duration * get_unit_multiplier(unit)?,
        })
    }

    fn as_chrono_duration(self) -> chrono::Duration {
        chrono::Duration::nanoseconds(self.duration)
    }

    pub fn nanoseconds(self) -> i64 {
        self.as_chrono_duration().num_nanoseconds().unwrap()
    }

    pub fn microseconds(self) -> i64 {
        self.as_chrono_duration().num_microseconds().unwrap()
    }

    pub fn milliseconds(self) -> i64 {
        self.as_chrono_duration().num_milliseconds()
    }

    pub fn seconds(self) -> i64 {
        self.as_chrono_duration().num_seconds()
    }

    pub fn minutes(self) -> i64 {
        self.as_chrono_duration().num_minutes()
    }

    pub fn hours(self) -> i64 {
        self.as_chrono_duration().num_hours()
    }

    pub fn days(self) -> i64 {
        self.as_chrono_duration().num_days()
    }

    pub fn weeks(self) -> i64 {
        self.as_chrono_duration().num_weeks()
    }

    #[allow(clippy::cast_precision_loss)]
    pub fn true_div(self, other: Self) -> f64 {
        self.duration as f64 / other.duration as f64
    }

    #[must_use]
    pub fn true_div_by_i64(self, other: i64) -> Self {
        Self::new(self.duration / other)
    }
}

impl Neg for Duration {
    type Output = Self;

    fn neg(self) -> Self::Output {
        Duration {
            duration: -self.duration,
        }
    }
}

impl Add for Duration {
    type Output = Self;

    fn add(self, other: Self) -> Self::Output {
        Duration {
            duration: self.duration + other.duration,
        }
    }
}

impl Add<DateTimeNaive> for Duration {
    type Output = DateTimeNaive;

    fn add(self, rhs: DateTimeNaive) -> Self::Output {
        rhs + self
    }
}

impl Add<DateTimeUtc> for Duration {
    type Output = DateTimeUtc;

    fn add(self, rhs: DateTimeUtc) -> Self::Output {
        rhs + self
    }
}

impl Sub for Duration {
    type Output = Self;

    fn sub(self, other: Self) -> Self::Output {
        Duration {
            duration: self.duration - other.duration,
        }
    }
}

impl Mul<i64> for Duration {
    type Output = Self;

    fn mul(self, other: i64) -> Self::Output {
        Duration {
            duration: self.duration * other,
        }
    }
}

impl Mul<f64> for Duration {
    type Output = Self;

    #[allow(clippy::cast_possible_truncation)]
    #[allow(clippy::cast_precision_loss)]
    fn mul(self, other: f64) -> Self::Output {
        Duration {
            duration: (self.duration as f64 * other) as i64,
        }
    }
}

impl Div for Duration {
    type Output = i64;

    fn div(self, other: Self) -> Self::Output {
        Integer::div_floor(&self.duration, &other.duration)
    }
}

impl Div<i64> for Duration {
    type Output = Duration;

    fn div(self, other: i64) -> Self::Output {
        Self::new(Integer::div_floor(&self.duration, &other))
    }
}

impl Div<f64> for Duration {
    type Output = Duration;

    #[allow(clippy::cast_possible_truncation)]
    #[allow(clippy::cast_precision_loss)]
    fn div(self, other: f64) -> Self::Output {
        Self::new((self.duration as f64 / other) as i64)
    }
}

impl Rem for Duration {
    type Output = Duration;

    fn rem(self, other: Self) -> Self::Output {
        Self::new(Integer::mod_floor(&self.duration, &other.duration))
    }
}

impl Display for Duration {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        let timeunits = vec![
            (1_000_000_000 * 60 * 60 * 24, "d"),
            (1_000_000_000 * 60 * 60, "h"),
            (1_000_000_000 * 60, "m"),
            (1_000_000_000, "s"),
            (1, "ns"),
        ];
        let mut output = vec![];
        let mut remaining_nanoseconds = self.duration;
        for (num_nanoseconds, unit_name) in timeunits {
            if remaining_nanoseconds / num_nanoseconds != 0 {
                output.push(format!(
                    "{}{}",
                    remaining_nanoseconds / num_nanoseconds,
                    unit_name
                ));
                remaining_nanoseconds %= num_nanoseconds;
            }
        }
        write!(fmt, "{}", output.join(" "))
    }
}

fn to_utc_from_timezone<Tz>(
    naive_local: chrono::NaiveDateTime,
    timezone: &str,
) -> DataResult<DateTimeUtc>
where
    Tz: TimeZone + FromStr,
    <Tz as FromStr>::Err: std::fmt::Display,
{
    let tz = match timezone.parse::<Tz>() {
        Ok(tz) => Ok(tz),
        Err(e) => Err(DataError::ParseError(format!(
            "cannot parse time zone {timezone:?}: {e}"
        ))),
    }?;
    let localized = tz.from_local_datetime(&naive_local);
    match localized {
        LocalResult::Single(localized) | LocalResult::Ambiguous(_, localized) => {
            localized.try_into()
        }
        LocalResult::None => {
            // This NaiveDateTime doesn't exist in a given timezone.
            // We try getting a first date after this.
            let moved = naive_local + chrono::Duration::try_minutes(30).unwrap();
            let rounded = moved
                .duration_round(chrono::Duration::try_hours(1).unwrap())
                .unwrap();
            let localized = tz.from_local_datetime(&rounded);
            if let LocalResult::Single(localized) = localized {
                localized.try_into()
            } else {
                Err(DataError::DateTimeConversionError {
                    value: naive_local.to_string(),
                    timezone: timezone.to_string(),
                })
            }
        }
    }
}

pub fn to_naive_in_timezone<Tz>(
    naive_utc: chrono::NaiveDateTime,
    timezone: &str,
) -> DataResult<DateTimeNaive>
where
    Tz: TimeZone + FromStr,
    <Tz as FromStr>::Err: std::fmt::Display,
{
    match timezone.parse::<Tz>() {
        Ok(tz) => {
            let localized = tz.from_utc_datetime(&naive_utc);
            let naive_local = localized.naive_local();
            naive_local.try_into()
        }
        Err(e) => Err(DataError::ParseError(format!(
            "cannot parse time zone {timezone:?}: {e}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::DateTimeUtc;

    const ISO_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.f%z";

    #[test]
    fn strptime_accepts_z_suffix_as_utc() {
        let with_z = DateTimeUtc::strptime("2025-01-01T00:00:00Z", ISO_FORMAT).unwrap();
        let with_offset =
            DateTimeUtc::strptime("2025-01-01T00:00:00+00:00", ISO_FORMAT).unwrap();
        assert_eq!(with_z, with_offset);
    }

    #[test]
    fn strptime_accepts_z_suffix_with_nanoseconds() {
        let with_z =
            DateTimeUtc::strptime("2025-01-01T00:00:00.000000016Z", ISO_FORMAT).unwrap();
        let with_offset =
            DateTimeUtc::strptime("2025-01-01T00:00:00.000000016+00:00", ISO_FORMAT).unwrap();
        assert_eq!(with_z, with_offset);
    }

    #[test]
    fn strptime_still_normalizes_nonzero_offsets() {
        let ist = DateTimeUtc::strptime("2025-01-01T05:30:00+05:30", ISO_FORMAT).unwrap();
        let utc = DateTimeUtc::strptime("2025-01-01T00:00:00Z", ISO_FORMAT).unwrap();
        assert_eq!(ist, utc);
    }
}
