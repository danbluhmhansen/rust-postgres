use std::{
    error::Error,
    fmt,
    ops::{Bound, Range, RangeFrom, RangeFull, RangeInclusive, RangeTo, RangeToInclusive},
};

use bytes::BytesMut;
use postgres_protocol::types::RangeBound;

use crate::{FromSql, IsNull, Kind, ToSql, Type};

/// A Postgres range.
#[derive(Debug)]
pub enum PgRange<Idx> {
    /// An empty range.
    Empty,
    /// A nonempty range.
    Nonempty {
        /// The lower bound.
        lower: Bound<Idx>,
        /// The upper bound.
        upper: Bound<Idx>,
    },
}

/// An error indicating a [`Range`] cannot be represented by a std range type.
#[derive(Debug, Clone, Copy)]
pub struct RangeConversionError {
    target: &'static str,
}

impl RangeConversionError {
    fn new(target: &'static str) -> Self {
        Self { target }
    }
}

impl fmt::Display for RangeConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "range cannot be represented as std::ops::{}",
            self.target
        )
    }
}

impl Error for RangeConversionError {}

impl<Idx> From<Range<Idx>> for PgRange<Idx> {
    fn from(value: Range<Idx>) -> Self {
        PgRange::Nonempty {
            lower: Bound::Included(value.start),
            upper: Bound::Excluded(value.end),
        }
    }
}

impl<Idx> From<RangeInclusive<Idx>> for PgRange<Idx> {
    fn from(value: RangeInclusive<Idx>) -> Self {
        let (lower, upper) = value.into_inner();
        PgRange::Nonempty {
            lower: Bound::Included(lower),
            upper: Bound::Included(upper),
        }
    }
}

impl<Idx> From<RangeFrom<Idx>> for PgRange<Idx> {
    fn from(value: RangeFrom<Idx>) -> Self {
        PgRange::Nonempty {
            lower: Bound::Included(value.start),
            upper: Bound::Unbounded,
        }
    }
}

impl<Idx> From<RangeTo<Idx>> for PgRange<Idx> {
    fn from(value: RangeTo<Idx>) -> Self {
        PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Excluded(value.end),
        }
    }
}

impl<Idx> From<RangeToInclusive<Idx>> for PgRange<Idx> {
    fn from(value: RangeToInclusive<Idx>) -> Self {
        PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Included(value.end),
        }
    }
}

impl<Idx> From<RangeFull> for PgRange<Idx> {
    fn from(_: RangeFull) -> Self {
        PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for Range<Idx> {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Included(start),
                upper: Bound::Excluded(end),
            } => Ok(start..end),
            _ => Err(RangeConversionError::new("Range")),
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for RangeInclusive<Idx> {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Included(start),
                upper: Bound::Included(end),
            } => Ok(start..=end),
            _ => Err(RangeConversionError::new("RangeInclusive")),
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for RangeFrom<Idx> {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Included(start),
                upper: Bound::Unbounded,
            } => Ok(start..),
            _ => Err(RangeConversionError::new("RangeFrom")),
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for RangeTo<Idx> {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Unbounded,
                upper: Bound::Excluded(end),
            } => Ok(..end),
            _ => Err(RangeConversionError::new("RangeTo")),
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for RangeToInclusive<Idx> {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Unbounded,
                upper: Bound::Included(end),
            } => Ok(..=end),
            _ => Err(RangeConversionError::new("RangeToInclusive")),
        }
    }
}

impl<Idx> TryFrom<PgRange<Idx>> for RangeFull {
    type Error = RangeConversionError;

    fn try_from(value: PgRange<Idx>) -> Result<Self, Self::Error> {
        match value {
            PgRange::Nonempty {
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            } => Ok(..),
            _ => Err(RangeConversionError::new("RangeFull")),
        }
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for Range<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let ty = match *ty.kind() {
            Kind::Range(ref ty) => ty,
            _ => panic!("expected range type"),
        };
        postgres_protocol::types::range_from_sql(raw).and_then(|r| match r {
            postgres_protocol::types::Range::Nonempty(
                RangeBound::Inclusive(Some(lower)),
                RangeBound::Exclusive(Some(upper)),
            ) => Ok(Idx::from_sql(ty, lower)?..Idx::from_sql(ty, upper)?),
            _ => Err(RangeConversionError::new("Range").into()),
        })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if Idx::accepts(inner))
    }
}

impl<'a, Idx: FromSql<'a>> FromSql<'a> for PgRange<Idx> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let ty = match *ty.kind() {
            Kind::Range(ref ty) => ty,
            _ => panic!("expected range type"),
        };
        postgres_protocol::types::range_from_sql(raw).and_then(|r| {
            Ok(match r {
                postgres_protocol::types::Range::Empty => PgRange::Empty,
                postgres_protocol::types::Range::Nonempty(lower, upper) => PgRange::Nonempty {
                    lower: match lower {
                        RangeBound::Inclusive(Some(lower)) => {
                            Bound::Included(Idx::from_sql(ty, lower)?)
                        }
                        RangeBound::Exclusive(Some(lower)) => {
                            Bound::Excluded(Idx::from_sql(ty, lower)?)
                        }
                        _ => Bound::Unbounded,
                    },
                    upper: match upper {
                        RangeBound::Inclusive(Some(upper)) => {
                            Bound::Included(Idx::from_sql(ty, upper)?)
                        }
                        RangeBound::Exclusive(Some(upper)) => {
                            Bound::Excluded(Idx::from_sql(ty, upper)?)
                        }
                        _ => Bound::Unbounded,
                    },
                },
            })
        })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if Idx::accepts(inner))
    }
}

impl<Idx: ToSql> ToSql for Range<Idx> {
    fn to_sql(&self, ty: &Type, w: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let ty = match *ty.kind() {
            Kind::Range(ref ty) => ty,
            _ => panic!("expected range type"),
        };
        postgres_protocol::types::range_to_sql(
            |w| {
                self.start
                    .to_sql(ty, w)
                    .map(postgres_protocol::IsNull::from)
                    .map(RangeBound::Inclusive)
            },
            |w| {
                self.end
                    .to_sql(ty, w)
                    .map(postgres_protocol::IsNull::from)
                    .map(RangeBound::Exclusive)
            },
            w,
        )
        .map(|_| IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if <&Idx as ToSql>::accepts(inner))
    }

    to_sql_checked!();
}

impl<Idx: ToSql> ToSql for PgRange<Idx> {
    fn to_sql(&self, ty: &Type, w: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let ty = match *ty.kind() {
            Kind::Range(ref ty) => ty,
            _ => panic!("expected range type"),
        };
        match self {
            PgRange::Empty => {
                postgres_protocol::types::empty_range_to_sql(w);
                Ok(())
            }
            PgRange::Nonempty { lower, upper } => postgres_protocol::types::range_to_sql(
                |w| match lower {
                    Bound::Included(lower) => lower
                        .to_sql(ty, w)
                        .map(postgres_protocol::IsNull::from)
                        .map(RangeBound::Inclusive),
                    Bound::Excluded(lower) => lower
                        .to_sql(ty, w)
                        .map(postgres_protocol::IsNull::from)
                        .map(RangeBound::Exclusive),
                    Bound::Unbounded => Ok(RangeBound::Unbounded),
                },
                |w| match upper {
                    Bound::Included(upper) => upper
                        .to_sql(ty, w)
                        .map(postgres_protocol::IsNull::from)
                        .map(RangeBound::Inclusive),
                    Bound::Excluded(upper) => upper
                        .to_sql(ty, w)
                        .map(postgres_protocol::IsNull::from)
                        .map(RangeBound::Exclusive),
                    Bound::Unbounded => Ok(RangeBound::Unbounded),
                },
                w,
            ),
        }
        .map(|_| IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty.kind(), Kind::Range(ref inner) if <&Idx as ToSql>::accepts(inner))
    }

    to_sql_checked!();
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::PgRange;

    #[test]
    fn from_std_range() {
        let range: PgRange<i32> = (1..10).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Included(1)));
                assert!(matches!(upper, Bound::Excluded(10)));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn from_std_range_inclusive() {
        let range: PgRange<i32> = (1..=10).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Included(1)));
                assert!(matches!(upper, Bound::Included(10)));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn from_std_range_from() {
        let range: PgRange<i32> = (1..).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Included(1)));
                assert!(matches!(upper, Bound::Unbounded));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn from_std_range_to() {
        let range: PgRange<i32> = (..10).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Unbounded));
                assert!(matches!(upper, Bound::Excluded(10)));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn from_std_range_to_inclusive() {
        let range: PgRange<i32> = (..=10).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Unbounded));
                assert!(matches!(upper, Bound::Included(10)));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn from_std_range_full() {
        let range: PgRange<i32> = (..).into();
        match range {
            PgRange::Nonempty { lower, upper } => {
                assert!(matches!(lower, Bound::Unbounded));
                assert!(matches!(upper, Bound::Unbounded));
            }
            PgRange::Empty => panic!("unexpected empty range"),
        }
    }

    #[test]
    fn into_std_range() {
        let range = PgRange::Nonempty {
            lower: Bound::Included(1),
            upper: Bound::Excluded(10),
        };
        let std_range = std::ops::Range::<i32>::try_from(range).unwrap();
        assert_eq!(std_range, 1..10);
    }

    #[test]
    fn into_std_range_inclusive() {
        let range = PgRange::Nonempty {
            lower: Bound::Included(1),
            upper: Bound::Included(10),
        };
        let std_range = std::ops::RangeInclusive::<i32>::try_from(range).unwrap();
        assert_eq!(std_range, 1..=10);
    }

    #[test]
    fn into_std_range_from() {
        let range = PgRange::Nonempty {
            lower: Bound::Included(1),
            upper: Bound::Unbounded,
        };
        let std_range = std::ops::RangeFrom::<i32>::try_from(range).unwrap();
        assert_eq!(std_range.start, 1);
    }

    #[test]
    fn into_std_range_to() {
        let range = PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Excluded(10),
        };
        let std_range = std::ops::RangeTo::<i32>::try_from(range).unwrap();
        assert_eq!(std_range.end, 10);
    }

    #[test]
    fn into_std_range_to_inclusive() {
        let range = PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Included(10),
        };
        let std_range = std::ops::RangeToInclusive::<i32>::try_from(range).unwrap();
        assert_eq!(std_range.end, 10);
    }

    #[test]
    fn into_std_range_full() {
        let range: PgRange<i32> = PgRange::Nonempty {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        };
        std::ops::RangeFull::try_from(range).unwrap();
    }

    #[test]
    fn into_std_range_error() {
        let range = PgRange::Nonempty {
            lower: Bound::Included(1),
            upper: Bound::Included(10),
        };
        assert!(std::ops::Range::<i32>::try_from(range).is_err());
    }
}
