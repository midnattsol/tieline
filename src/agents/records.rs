//! Preserve the checkpoint representation of a map while tracking changed keys.
//! Only durable services enable tracking, after the first snapshot of a session.
use super::*;
use std::borrow::Borrow;

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Records<K: Ord, V> {
    data: BTreeMap<K, V>,
    // Whether the key existed before the first change in this transaction.
    #[serde(skip)]
    changes: Option<BTreeMap<K, bool>>,
}

impl<K: Ord, V> Default for Records<K, V> {
    fn default() -> Self {
        Self {
            data: BTreeMap::new(),
            changes: None,
        }
    }
}

// Intentionally no DerefMut. All mutation paths must record their keys.
impl<K: Ord, V> std::ops::Deref for Records<K, V> {
    type Target = BTreeMap<K, V>;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl<K: Ord + Clone, V> Records<K, V> {
    pub(super) fn take_changes(&mut self) -> BTreeMap<K, bool> {
        self.changes.replace(BTreeMap::new()).unwrap_or_default()
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        if let Some(changes) = &mut self.changes {
            changes
                .entry(key.clone())
                .or_insert_with(|| self.data.contains_key(&key));
        }
        self.data.insert(key, value);
    }

    pub(super) fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        if let Some(changes) = &mut self.changes {
            changes
                .entry(self.data.get_key_value(key)?.0.clone())
                .or_insert(true);
        }
        self.data.get_mut(key)
    }

    pub(super) fn remove<Q: Ord + ?Sized>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
    {
        if let Some((key, _)) = self.data.remove_entry(key)
            && let Some(changes) = &mut self.changes
        {
            changes.entry(key).or_insert(true);
        }
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        self.data.retain(|key, value| {
            if keep(key, value) {
                return true;
            }
            if let Some(changes) = &mut self.changes {
                changes.entry(key.clone()).or_insert(true);
            }
            false
        });
    }
}
