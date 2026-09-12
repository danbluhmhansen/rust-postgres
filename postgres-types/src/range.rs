//! `ToSql` / `FromSql` implementations for Postgres range types.
//!
//! This covers both the `postgres_protocol::types::Range` type as well as the
//! standard library range types in `std::ops`, which map to Postgres ranges
//! with strictly matching bound shapes:
//!
//! | Rust type                | Postgres shape                  |
//! |------------------------- |---------------------------------|
//! | `Range<Idx>` (`a..b`)    | `Included(a), Excluded(b)`      |
//! | `RangeFrom<Idx>` (`a..`) | `Included(a), Unbounded`        |
//! | `RangeTo<Idx>` (`..b`)   | `Unbounded, Excluded(b)`        |
//! | `RangeFull` (`..`)       | `Unbounded, Unbounded`          |
//! | `RangeInclusive<Idx>`    | `Included(a), Included(b)`      |
//! | `RangeToInclusive<Idx>`  | `Unbounded, Included(b)`        |
//!
//! Decoding is strict: a Postgres value whose bounds do not have exactly the
//! shape above (including `Empty`) is an error.

use bytes::BytesMut;
use postgres_protocol::types::{self, Range as PgRange};
use std::error::Error;
use std::ops::{
    Bound, Range as StdRange, RangeFrom, RangeFull, RangeInclusive, RangeTo, RangeToInclusive,
};

use super::{FromSql, IsNull, Kind, ToSql, Type};

fn range_member_type(ty: &Type) -> &Type {
    match *ty.kind() {
        Kind::Range(ref member) => member,
        _ => panic!("expected range type"),
    }
}

fn convert_range_bound<'a, Idx: FromSql<'a>>(
    member_type: &Type,
    bound: Bound<Option<&'a [u8]>>,
) -> Result<Bound<Idx>, Box<dyn Error + Sync + Send>> {
    match bound {
        Bound::Unbounded => Ok(Bound::Unbounded),
        Bound::Included(value) => Ok(Bound::Included(Idx::from_sql_nullable(member_type, value)?)),
        Bound::Excluded(value) => Ok(Bound::Excluded(Idx::from_sql_nullable(member_type, value)?)),
    }
}

fn encode_range_bound<Idx: ToSql>(
    bound: &Bound<Idx>,
    member_type: &Type,
    buf: &mut BytesMut,
) -> Result<Bound<IsNull>, Box<dyn Error + Sync + Send>> {
    match bound {
        Bound::Unbounded => Ok(Bound::Unbounded),
        Bound::Included(value) => Ok(Bound::Included(value.to_sql(member_type, buf)?)),
        Bound::Excluded(value) => Ok(Bound::Excluded(value.to_sql(member_type, buf)?)),
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for PgRange<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let member_type = range_member_type(ty);
        match types::range_from_sql(raw)? {
            PgRange::Empty => Ok(PgRange::Empty),
            PgRange::Nonempty(lower, upper) => Ok(PgRange::Nonempty(
                convert_range_bound(member_type, lower)?,
                convert_range_bound(member_type, upper)?,
            )),
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if Idx::accepts(inner))
    }
}

impl<Idx: ToSql> ToSql for PgRange<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let member_type = range_member_type(ty);
        match self {
            PgRange::Empty => {
                types::empty_range_to_sql(out);
                Ok(IsNull::No)
            }
            PgRange::Nonempty(lower, upper) => {
                types::range_to_sql(
                    |buf| encode_range_bound(lower, member_type, buf),
                    |buf| encode_range_bound(upper, member_type, buf),
                    out,
                )?;
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if Idx::accepts(inner))
    }

    to_sql_checked!();
}

// `ToSql` implementations for std range types.
//
// These delegate to the `ToSql` implementation for `PgRange` via the
// `From<std range> for PgRange` conversions in `postgres-protocol` (built over
// references thanks to the blanket `impl ToSql for &T`).

impl<Idx: ToSql> ToSql for StdRange<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        PgRange::Nonempty(Bound::Included(&self.start), Bound::Excluded(&self.end)).to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }

    to_sql_checked!();
}

impl<Idx: ToSql> ToSql for RangeFrom<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        PgRange::Nonempty(Bound::Included(&self.start), Bound::Unbounded).to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }

    to_sql_checked!();
}

impl<Idx: ToSql> ToSql for RangeTo<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        PgRange::Nonempty(Bound::Unbounded, Bound::Excluded(&self.end)).to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }

    to_sql_checked!();
}

impl ToSql for RangeFull {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // Validate the target is a range type for consistency with the other impls.
        range_member_type(ty);
        types::range_to_sql(|_| Ok(Bound::Unbounded), |_| Ok(Bound::Unbounded), out)?;
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(_))
    }

    to_sql_checked!();
}

impl<Idx: ToSql> ToSql for RangeInclusive<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        PgRange::Nonempty(Bound::Included(self.start()), Bound::Included(self.end()))
            .to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }

    to_sql_checked!();
}

impl<Idx: ToSql> ToSql for RangeToInclusive<Idx> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        PgRange::Nonempty(Bound::Unbounded, Bound::Included(&self.end)).to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }

    to_sql_checked!();
}

// `FromSql` implementations for std range types.
//
// These decode via the `FromSql` implementation for `PgRange` and then use the
// `TryFrom<PgRange<Idx>>` conversions in `postgres-protocol`, which enforce
// the strict bound shapes (including rejecting `Empty`).

impl<'a, Idx: FromSql<'a>> FromSql<'a> for StdRange<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PgRange::<Idx>::from_sql(ty, raw)?.try_into()?)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for RangeFrom<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PgRange::<Idx>::from_sql(ty, raw)?.try_into()?)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for RangeTo<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PgRange::<Idx>::from_sql(ty, raw)?.try_into()?)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }
}

impl<'a> FromSql<'a> for RangeFull {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        range_member_type(ty);
        match types::range_from_sql(raw)? {
            PgRange::Empty => Err("empty range cannot be converted to std::ops::RangeFull".into()),
            PgRange::Nonempty(lower, upper) => match (lower, upper) {
                (Bound::Unbounded, Bound::Unbounded) => Ok(..),
                _ => Err("unexpected bounds for std::ops::RangeFull".into()),
            },
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(_))
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for RangeInclusive<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PgRange::<Idx>::from_sql(ty, raw)?.try_into()?)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for RangeToInclusive<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(PgRange::<Idx>::from_sql(ty, raw)?.try_into()?)
    }

    fn accepts(ty: &Type) -> bool {
        PgRange::<Idx>::accepts(ty)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::ops::Bound as StdBound;

    fn range_round_trip(ty: &Type, value: &PgRange<i32>) -> PgRange<i32> {
        let mut buf = BytesMut::new();
        assert!(matches!(value.to_sql(ty, &mut buf).unwrap(), IsNull::No));
        PgRange::<i32>::from_sql(ty, &buf).unwrap()
    }

    #[test]
    fn range_accepts() {
        assert!(<PgRange<i32> as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<PgRange<i32> as FromSql>::accepts(&Type::INT4_RANGE));
        assert!(!<PgRange<i32> as ToSql>::accepts(&Type::INT8_RANGE));
        assert!(!<PgRange<i32> as FromSql>::accepts(&Type::INT8_RANGE));
        assert!(!<PgRange<i32> as ToSql>::accepts(&Type::INT4));
        assert!(<PgRange<i64> as ToSql>::accepts(&Type::INT8_RANGE));

        let custom = Type::new(
            "floatrange".to_string(),
            12345,
            Kind::Range(Type::FLOAT8),
            "public".to_string(),
        );
        assert!(<PgRange<f64> as ToSql>::accepts(&custom));
        assert!(<PgRange<f64> as FromSql>::accepts(&custom));
        assert!(!<PgRange<i32> as FromSql>::accepts(&custom));
    }

    #[test]
    fn range_round_trips() {
        let cases = [
            PgRange::Empty,
            PgRange::Nonempty(Bound::Included(1), Bound::Excluded(10)),
            PgRange::Nonempty(Bound::Excluded(1), Bound::Included(10)),
            PgRange::Nonempty(Bound::Unbounded, Bound::Excluded(10)),
            PgRange::Nonempty(Bound::Included(1), Bound::Unbounded),
            PgRange::Nonempty(Bound::Unbounded, Bound::Unbounded),
        ];
        for value in &cases {
            assert_eq!(&range_round_trip(&Type::INT4_RANGE, value), value);
        }
    }

    #[test]
    fn range_null_bound_is_strict() {
        let mut buf = BytesMut::new();
        types::range_to_sql(
            |_| Ok(Bound::Included(IsNull::Yes)),
            |_| Ok(Bound::Unbounded),
            &mut buf,
        )
        .unwrap();

        assert!(<PgRange<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());

        assert_eq!(
            <PgRange<Option<i32>> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).unwrap(),
            PgRange::Nonempty(Bound::Included(None), Bound::Unbounded)
        );
    }

    #[test]
    fn range_option_none_bound_round_trip() {
        let value: PgRange<Option<i32>> =
            PgRange::Nonempty(Bound::Included(None), Bound::Excluded(Some(5)));
        let mut buf = BytesMut::new();
        value.to_sql(&Type::INT4_RANGE, &mut buf).unwrap();
        assert_eq!(
            <PgRange<Option<i32>> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).unwrap(),
            value
        );
    }

    #[test]
    fn range_wrong_type() {
        let value: PgRange<i32> = PgRange::Nonempty(Bound::Included(1), Bound::Included(2));
        let mut buf = BytesMut::new();
        assert!(value.to_sql_checked(&Type::INT8_RANGE, &mut buf).is_err());
    }

    fn round_trip<Idx>(ty: &Type, value: &Idx) -> Vec<u8>
    where
        Idx: ToSql,
    {
        let mut buf = BytesMut::new();
        assert!(matches!(value.to_sql(ty, &mut buf).unwrap(), IsNull::No));
        buf.to_vec()
    }

    fn from_sql<Idx>(ty: &Type, buf: &[u8]) -> Idx
    where
        Idx: for<'b> FromSql<'b>,
    {
        Idx::from_sql(ty, buf).unwrap()
    }

    #[test]
    fn std_range_round_trip() {
        let buf = round_trip(&Type::INT4_RANGE, &(1..10));
        assert_eq!(from_sql::<StdRange<i32>>(&Type::INT4_RANGE, &buf), 1..10);

        let buf = round_trip(&Type::INT4_RANGE, &(1..));
        assert_eq!(from_sql::<RangeFrom<i32>>(&Type::INT4_RANGE, &buf), 1..);

        let buf = round_trip(&Type::INT4_RANGE, &(..10));
        assert_eq!(from_sql::<RangeTo<i32>>(&Type::INT4_RANGE, &buf), ..10);

        let buf = round_trip(&Type::INT4_RANGE, &(..));
        assert_eq!(from_sql::<RangeFull>(&Type::INT4_RANGE, &buf), ..);

        // `RangeInclusive` / `RangeToInclusive` are only meaningful for
        // continuous types; int4range canonicalizes them on the server, so
        // exercise the binary encoding directly with a custom range type.
        let custom = Type::new(
            "floatrange".to_string(),
            12345,
            Kind::Range(Type::FLOAT8),
            "public".to_string(),
        );
        let buf = round_trip(&custom, &(1.0..=2.0));
        assert_eq!(from_sql::<RangeInclusive<f64>>(&custom, &buf), 1.0..=2.0);

        let buf = round_trip(&custom, &(..=2.0));
        assert_eq!(from_sql::<RangeToInclusive<f64>>(&custom, &buf), ..=2.0);
    }

    #[test]
    fn std_range_accepts() {
        assert!(<StdRange<i32> as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<StdRange<i32> as FromSql>::accepts(&Type::INT4_RANGE));
        assert!(!<StdRange<i32> as ToSql>::accepts(&Type::INT8_RANGE));
        assert!(!<StdRange<i32> as FromSql>::accepts(&Type::INT8_RANGE));
        assert!(!<StdRange<i32> as ToSql>::accepts(&Type::INT4));
        assert!(<StdRange<i64> as ToSql>::accepts(&Type::INT8_RANGE));

        assert!(<RangeFrom<i32> as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<RangeTo<i32> as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<RangeInclusive<i32> as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<RangeToInclusive<i32> as ToSql>::accepts(&Type::INT4_RANGE));

        assert!(<RangeFull as ToSql>::accepts(&Type::INT4_RANGE));
        assert!(<RangeFull as ToSql>::accepts(&Type::INT8_RANGE));
        assert!(<RangeFull as FromSql>::accepts(&Type::INT4_RANGE));
        assert!(!<RangeFull as ToSql>::accepts(&Type::INT4));
        assert!(!<RangeFull as FromSql>::accepts(&Type::INT4));
    }

    #[test]
    fn std_range_rejects_mismatched_bounds() {
        // `[1,10)` cannot decode as `RangeInclusive`, `..`, etc.
        let mut buf = BytesMut::new();
        PgRange::Nonempty(StdBound::Included(1), StdBound::Excluded(10))
            .to_sql(&Type::INT4_RANGE, &mut buf)
            .unwrap();

        assert!(<StdRange<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_ok());
        assert!(<RangeInclusive<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeFrom<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeTo<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeFull as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());

        // `(,)` cannot decode as bounded std ranges.
        let mut buf = BytesMut::new();
        PgRange::<i32>::Nonempty(StdBound::Unbounded, StdBound::Unbounded)
            .to_sql(&Type::INT4_RANGE, &mut buf)
            .unwrap();
        assert!(<RangeFull as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_ok());
        assert!(<StdRange<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
    }

    #[test]
    fn std_range_rejects_empty() {
        let mut buf = BytesMut::new();
        PgRange::<i32>::Empty
            .to_sql(&Type::INT4_RANGE, &mut buf)
            .unwrap();

        assert!(<StdRange<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeFrom<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeTo<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeFull as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeInclusive<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
        assert!(<RangeToInclusive<i32> as FromSql>::from_sql(&Type::INT4_RANGE, &buf).is_err());
    }

    #[test]
    fn std_range_wrong_type() {
        let mut buf = BytesMut::new();
        assert!((1..2).to_sql_checked(&Type::INT8_RANGE, &mut buf).is_err());
        assert!((1..).to_sql_checked(&Type::INT8_RANGE, &mut buf).is_err());
        assert!((..2).to_sql_checked(&Type::INT8_RANGE, &mut buf).is_err());
        assert!((..).to_sql_checked(&Type::INT4, &mut buf).is_err());
    }
}
