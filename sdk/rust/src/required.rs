use std::error::Error as StdError;
use std::fmt;
use std::hash::{Hash, Hasher};

use bytes::{BufMut, BytesMut};
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};

use crate::*;

const MAX_REQUIRED: usize = 64;

/// Up to 64 consumer names that must each receive an event, whatever their
/// filters, including a name that has not registered on the lane yet. Its copy
/// waits, payload included, until `create_consumer_group` adopts it.
///
/// Build a set once and reuse it: the names are validated, deduplicated and
/// sorted, and the `text[]` parameter is encoded only here. Clones share it.
/// An empty set means no required consumers.
#[derive(Clone)]
pub struct RequiredConsumers(Arc<Set>);

struct Set {
    names: Box<[String]>,
    // Precomputed so that the batch key hashes one word per event.
    hash: u64,
    // Binary text[] with element type text, sent as is. Empty for no names.
    param: Box<[u8]>,
}

/// The required set in an automatic batch key. Without a set it hashes
/// nothing, so a plain key hashes exactly as it did before 1.5.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct RequiredKey(pub(crate) Option<RequiredConsumers>);

impl Hash for RequiredKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        if let Some(set) = &self.0 {
            set.hash(state);
        }
    }
}

impl RequiredConsumers {
    pub fn new<I>(names: I) -> Result<Self>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let names = names.into_iter();
        // A small array or slice, the common case, allocates its list once.
        // Larger lists grow instead, which measured faster than one big block.
        let mut sorted = Vec::with_capacity(names.size_hint().0.min(16));
        for name in names {
            if sorted.len() == MAX_REQUIRED {
                return Err(Error::InvalidInput(
                    "expected 0..=64 required consumer names",
                ));
            }
            let name = name.as_ref();
            check_name(name, 128)?;
            sorted.push(name.to_owned());
        }
        // PostgreSQL compares these names under the C collation: byte order.
        sorted.sort_unstable();
        sorted.dedup();
        let mut hasher = std::hash::DefaultHasher::new();
        sorted.hash(&mut hasher);
        Ok(Self(Arc::new(Set {
            param: text_array(&sorted),
            hash: hasher.finish(),
            names: sorted.into_boxed_slice(),
        })))
    }

    /// Sorted by bytes and distinct.
    pub fn names(&self) -> &[String] {
        &self.0.names
    }

    pub fn len(&self) -> usize {
        self.0.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.names.is_empty()
    }
}

// PostgreSQL's own encoding of '{}': no dimensions.
const EMPTY_TEXT_ARRAY: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 25];

/// Binary text[] with element type text. Names are at most 128 bytes and 64
/// in number, so every length fits an i32.
fn text_array(names: &[String]) -> Box<[u8]> {
    if names.is_empty() {
        return Box::default();
    }
    let size = 20 + names.iter().map(|name| 4 + name.len()).sum::<usize>();
    let mut param = Vec::with_capacity(size);
    param.put_i32(1); // dimensions
    param.put_i32(0); // no NULLs
    param.put_u32(Type::TEXT.oid());
    param.put_i32(names.len() as i32);
    param.put_i32(1); // lower bound
    for name in names {
        param.put_i32(name.len() as i32);
        param.put_slice(name.as_bytes());
    }
    debug_assert_eq!(param.len(), size);
    // Exact capacity, so this does not reallocate.
    param.into_boxed_slice()
}

impl PartialEq for RequiredConsumers {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || (self.0.hash == other.0.hash && self.0.names == other.0.names)
    }
}

impl Eq for RequiredConsumers {}

impl Hash for RequiredConsumers {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.hash);
    }
}

impl fmt::Debug for RequiredConsumers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RequiredConsumers")
            .field(&self.0.names)
            .finish()
    }
}

impl ToSql for RequiredConsumers {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Send + Sync>> {
        if self.0.param.is_empty() {
            out.extend_from_slice(&EMPTY_TEXT_ARRAY);
        } else {
            out.extend_from_slice(&self.0.param);
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TEXT_ARRAY
    }

    to_sql_checked!();
}

/// The set an event routes, or None when it names no consumers.
pub(crate) fn required<'a>(event: &Event<'a>) -> Option<&'a RequiredConsumers> {
    event.required.filter(|set| !set.is_empty())
}

/// One statement routes one set. Identical sets usually share a reference.
pub(crate) fn same_required(a: Option<&RequiredConsumers>, b: Option<&RequiredConsumers>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b) || a == b,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::BuildHasher;

    #[test]
    fn sets_are_canonical_and_compare_by_value() {
        let a = RequiredConsumers::new(["c", "b", "c"]).unwrap();
        assert_eq!(a.names(), ["b", "c"]);
        let b = RequiredConsumers::new(vec!["b".to_string(), "c".to_string()]).unwrap();
        assert_eq!(a, b);
        let state = std::hash::RandomState::new();
        assert_eq!(state.hash_one(&a), state.hash_one(&b));
        assert_ne!(a, RequiredConsumers::new(["b"]).unwrap());
        assert!(
            RequiredConsumers::new(Vec::<&str>::new())
                .unwrap()
                .is_empty()
        );
        // Byte order, as the C collation sorts.
        assert_eq!(
            RequiredConsumers::new(["é", "z", "Z"]).unwrap().names(),
            ["Z", "z", "é"]
        );
    }

    #[test]
    fn names_are_validated() {
        for bad in [" x", "x ", "", "a\u{7}b"] {
            assert!(RequiredConsumers::new([bad]).is_err(), "{bad:?}");
        }
        assert!(RequiredConsumers::new(["x".repeat(129)]).is_err());
        assert!(RequiredConsumers::new(["x".repeat(128)]).is_ok());
        let many: Vec<_> = (0..65).map(|i| format!("n{i}")).collect();
        assert!(RequiredConsumers::new(&many).is_err());
        assert_eq!(RequiredConsumers::new(&many[..64]).unwrap().len(), 64);
    }

    #[test]
    fn empty_sets_are_absent_and_events_compare_sets() {
        let empty = RequiredConsumers::new(Vec::<String>::new()).unwrap();
        let x = RequiredConsumers::new(["x"]).unwrap();
        let y = RequiredConsumers::new(["x"]).unwrap();
        let id = Uuid::nil();
        assert!(required(&Event::new(id, "t", b"")).is_none());
        assert!(required(&Event::new(id, "t", b"").with_required(&empty)).is_none());
        let event = Event::new(id, "t", b"").with_required(&x);
        assert_eq!(required(&event), Some(&y));
        assert!(same_required(Some(&x), Some(&y)));
        assert!(same_required(None, None));
        assert!(!same_required(Some(&x), None));
    }

    #[test]
    fn a_batch_key_without_a_set_hashes_nothing() {
        let hash = |key: &RequiredKey| {
            let mut hasher = std::hash::DefaultHasher::new();
            key.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(
            hash(&RequiredKey(None)),
            std::hash::DefaultHasher::new().finish()
        );
        let set = RequiredConsumers::new(["x"]).unwrap();
        assert_ne!(
            hash(&RequiredKey(Some(set.clone()))),
            hash(&RequiredKey(None))
        );
        assert!(RequiredKey(Some(set)) != RequiredKey(None));
    }

    #[test]
    fn the_parameter_is_a_binary_text_array() {
        let set = RequiredConsumers::new(["bb", "a"]).unwrap();
        let mut out = BytesMut::new();
        set.to_sql_checked(&Type::TEXT_ARRAY, &mut out).unwrap();
        let mut expected = vec![0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 25, 0, 0, 0, 2, 0, 0, 0, 1];
        expected.extend_from_slice(&[0, 0, 0, 1, b'a', 0, 0, 0, 2, b'b', b'b']);
        assert_eq!(&out[..], &expected[..]);
        assert!(set.to_sql_checked(&Type::INT4_ARRAY, &mut out).is_err());
        // An empty set has no dimensions, as PostgreSQL itself sends '{}'.
        let mut out = BytesMut::new();
        let empty = RequiredConsumers::new(Vec::<&str>::new()).unwrap();
        empty.to_sql_checked(&Type::TEXT_ARRAY, &mut out).unwrap();
        assert_eq!(&out[..], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 25]);
    }
}
