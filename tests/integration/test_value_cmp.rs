// Copyright © 2026 Pathway

use std::cmp::Ordering;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use ndarray::{arr1, arr2, ArrayD};
use ordered_float::OrderedFloat;
use pathway_engine::engine::value::Handle;
use pathway_engine::engine::{DateTimeNaive, DateTimeUtc, Duration, Key, PyObjectWrapper, Value};
use pyo3::prelude::*;
use pyo3::types::PyModule;
use serde_json::{json, Value as JsonValue};

// Independent copy of the original Value ordering, including declaration order.
// Tuple elements are converted recursively so the oracle does not call Value::cmp.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Baseline<'a> {
    None,
    Bool(bool),
    Int(i64),
    Float(OrderedFloat<f64>),
    Pointer(Key),
    String(&'a str),
    Bytes(&'a [u8]),
    Tuple(Vec<Baseline<'a>>),
    IntArray(&'a Handle<ArrayD<i64>>),
    FloatArray(&'a Handle<ArrayD<f64>>),
    DateTimeNaive(DateTimeNaive),
    DateTimeUtc(DateTimeUtc),
    Duration(Duration),
    Json(&'a Handle<JsonValue>),
    Error,
    PyObjectWrapper(&'a Handle<PyObjectWrapper>),
    Pending,
}

impl<'a> From<&'a Value> for Baseline<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::None => Self::None,
            Value::Bool(v) => Self::Bool(*v),
            Value::Int(v) => Self::Int(*v),
            Value::Float(v) => Self::Float(*v),
            Value::Pointer(v) => Self::Pointer(*v),
            Value::String(v) => Self::String(v.as_str()),
            Value::Bytes(v) => Self::Bytes(v.as_ref()),
            Value::Tuple(v) => Self::Tuple(v.iter().map(Self::from).collect()),
            Value::IntArray(v) => Self::IntArray(v),
            Value::FloatArray(v) => Self::FloatArray(v),
            Value::DateTimeNaive(v) => Self::DateTimeNaive(*v),
            Value::DateTimeUtc(v) => Self::DateTimeUtc(*v),
            Value::Duration(v) => Self::Duration(*v),
            Value::Json(v) => Self::Json(v),
            Value::Error => Self::Error,
            Value::PyObjectWrapper(v) => Self::PyObjectWrapper(v),
            Value::Pending => Self::Pending,
        }
    }
}

fn std_hash(value: &Value) -> u64 {
    let mut state = DefaultHasher::new();
    value.hash(&mut state);
    state.finish()
}

fn assert_comparison_matches_baseline(left: &Value, right: &Value) {
    let expected = Baseline::from(left).cmp(&Baseline::from(right));
    assert_eq!(left.cmp(right), expected, "{left:?} vs {right:?}");
    assert_eq!(left.partial_cmp(right), Some(expected));
    assert_eq!(left == right, expected == Ordering::Equal);
    assert_eq!(left < right, expected == Ordering::Less);
    assert_eq!(left > right, expected == Ordering::Greater);
    if expected == Ordering::Equal {
        assert_eq!(std_hash(left), std_hash(right));
    }
}

#[test]
fn tuple_order_shared_and_independent_allocations() {
    std::thread::Builder::new()
        .spawn(|| {
            let inner = Value::from(vec![Value::Int(1)]);
            let outer = Value::from(vec![inner.clone()]);
            let shared = outer.clone();
            let separate_outer = Value::from(vec![inner]);
            let separate_both = Value::from(vec![Value::from(vec![Value::Int(1)])]);
            let unequal = Value::from(vec![Value::from(vec![Value::Int(2)])]);

            assert_eq!(outer.cmp(&shared), Ordering::Equal);
            assert_eq!(outer.cmp(&separate_outer), Ordering::Equal);
            assert_eq!(outer.cmp(&separate_both), Ordering::Equal);
            assert_eq!(outer.cmp(&unequal), Ordering::Less);
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn value_comparison_matches_original_order_and_round_trips() {
    let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_b = f64::from_bits(0xfff8_0000_0000_0002);
    let shared = Value::from(vec![
        Value::None,
        Value::from(nan_a),
        Value::Error,
        Value::Pending,
        Value::from(vec![Value::from("nested"), Value::Int(4)]),
    ]);
    let independent = Value::from(vec![
        Value::None,
        Value::from(nan_b),
        Value::Error,
        Value::Pending,
        Value::from(vec![Value::from("nested"), Value::Int(4)]),
    ]);
    let mut values = vec![
        Value::None,
        Value::Bool(false),
        Value::Bool(true),
        Value::Int(i64::MIN),
        Value::Int(-1),
        Value::Int(0),
        Value::Int(i64::MAX),
        Value::from(f64::NEG_INFINITY),
        Value::from(-0.0),
        Value::from(0.0),
        Value::from(f64::INFINITY),
        Value::from(nan_a),
        Value::from(nan_b),
        Value::Pointer(Key::from_u128(0)),
        Value::Pointer(Key::from_u128(u128::MAX)),
        Value::from(""),
        Value::from("prefix"),
        Value::from("привет"),
        Value::from(&[] as &[u8]),
        Value::from(&[0u8, 255][..]),
        Value::from(Vec::<Value>::new()),
        shared.clone(),
        shared.clone(),
        independent,
        Value::from(arr1(&[1_i64, 2]).into_dyn()),
        Value::from(arr2(&[[1_i64, 2]]).into_dyn()),
        Value::from(arr1(&[nan_a, -0.0]).into_dyn()),
        Value::from(arr1(&[nan_b, 0.0]).into_dyn()),
        Value::DateTimeNaive(DateTimeNaive::new(-1)),
        Value::DateTimeUtc(DateTimeUtc::new(0)),
        Value::Duration(Duration::new(1)),
        Value::from(json!({"nested": [1, null, {"x": true}]})),
        Value::Error,
        Value::Pending,
    ];
    // Round trips use independent allocations for tuples, strings and handles.
    let restored = values
        .iter()
        .map(|v| bincode::deserialize::<Value>(&bincode::serialize(v).unwrap()).unwrap())
        .collect::<Vec<_>>();
    values.extend(restored);

    for left in &values {
        assert_comparison_matches_baseline(left, &left.clone());
        for right in &values {
            assert_comparison_matches_baseline(left, right);
        }
    }

    if let (Value::Tuple(a), Value::Tuple(b)) = (&values[21], &values[22]) {
        assert!(Arc::ptr_eq(a, b));
    } else {
        panic!("expected shared tuples");
    }
    if let (Value::Tuple(a), Value::Tuple(b)) = (&values[21], &values[23]) {
        assert!(!Arc::ptr_eq(a, b));
    } else {
        panic!("expected independent tuples");
    }
    assert_eq!(
        Key::for_value(&Value::from(nan_a)),
        Key::for_value(&Value::from(nan_b))
    );
    assert_eq!(
        Key::for_value(&Value::from(-0.0)),
        Key::for_value(&Value::from(0.0))
    );
    assert_eq!(
        Key::for_value(&Value::from(vec![Value::from(nan_a), Value::from(-0.0)])),
        Key::for_value(&Value::from(vec![Value::from(nan_b), Value::from(0.0)])),
    );
}

#[test]
fn comparing_nested_python_values_has_no_serializer_side_effects() {
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::from_code(
            py,
            c"class Probe:\n    calls = 0\n    value = 0\n    def __reduce__(self):\n        Probe.calls += 1\n        return (str, (f'payload-{self.value}',))\nobj = Probe()\n",
            c"probe.py",
            c"probe",
        )
        .unwrap();
        let obj = module.getattr("obj").unwrap();
        let class = module.getattr("Probe").unwrap();
        let calls = || class.getattr("calls").unwrap().extract::<usize>().unwrap();
        let wrapper = Value::from(PyObjectWrapper::new(obj.clone().unbind(), None));
        let after_construction = calls();
        assert!(after_construction > 0);

        let left = Value::from(vec![Value::from(vec![wrapper.clone()])]);
        let shared = left.clone();
        let separate = Value::from(vec![Value::from(vec![wrapper])]);
        assert_comparison_matches_baseline(&left, &shared);
        assert_comparison_matches_baseline(&left, &separate);
        assert_eq!(calls(), after_construction);

        obj.setattr("value", 1).unwrap();
        assert_comparison_matches_baseline(&left, &shared);
        assert_comparison_matches_baseline(&left, &separate);
        assert_eq!(calls(), after_construction);

        let before_serialization = calls();
        let bytes = bincode::serialize(&left).unwrap();
        let after_serialization = calls();
        assert!(after_serialization > before_serialization);
        let restored: Value = bincode::deserialize(&bytes).unwrap();
        assert_eq!(calls(), after_serialization);
        assert_comparison_matches_baseline(&left, &restored);
        assert_eq!(calls(), after_serialization);
        let _ = Key::for_value(&left);
        assert!(calls() > after_serialization); // HashInto still invokes Python.
    });
}
