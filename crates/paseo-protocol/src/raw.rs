//! Private field decoding after the enclosing wire schema has normalized a value.
//!
//! A separate trait keeps this path explicit and local to the generated model:
//! public Deserialize implementations always validate, including during reentry
//! and on other threads. No ambient "skip validation" state is used.
use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer};

use crate::{False, Nullable, Optional, True};

pub(crate) trait FromNormalized: Sized {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error>;
}

pub(crate) fn deserialize<'de, T: FromNormalized, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    T::from_normalized(deserializer)
}

// Containers must propagate the private path to their elements as well. Using
// ordinary Vec<T>/Nullable<T> deserialization here would reenter public validation.
#[derive(Deserialize)]
struct Field<T: FromNormalized>(#[serde(deserialize_with = "deserialize")] T);

impl<T: FromNormalized> FromNormalized for Vec<T> {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<Field<T>>::deserialize(deserializer)
            .map(|items| items.into_iter().map(|item| item.0).collect())
    }
}

impl<T: FromNormalized> FromNormalized for BTreeMap<String, T> {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        BTreeMap::<String, Field<T>>::deserialize(deserializer)
            .map(|items| items.into_iter().map(|(key, item)| (key, item.0)).collect())
    }
}

impl<T: FromNormalized> FromNormalized for Box<T> {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize(deserializer).map(Box::new)
    }
}

impl<T: FromNormalized> FromNormalized for Optional<T> {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize(deserializer).map(Self::Present)
    }
}

impl<T: FromNormalized> FromNormalized for Nullable<T> {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Option::<Field<T>>::deserialize(deserializer).map(|item| match item {
            Some(item) => Self::Value(item.0),
            None => Self::Null,
        })
    }
}

macro_rules! scalar {
    ($($ty:ty),* $(,)?) => { $(
        impl FromNormalized for $ty {
            fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                Self::deserialize(deserializer)
            }
        }
    )* };
}
scalar!(String, bool, f64, (), serde_json::Value, True, False);

impl FromNormalized for i64 {
    fn from_normalized<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Self::deserialize(deserializer)?;
        // An untagged union can fall back to an opaque object. Its extra fields
        // have not been normalized as the earlier typed variant's integers.
        // Keep that variant from claiming a value outside Zod's integer domain.
        if value.unsigned_abs() > 9_007_199_254_740_991 {
            return Err(serde::de::Error::custom("expected JavaScript safe integer"));
        }
        Ok(value)
    }
}
