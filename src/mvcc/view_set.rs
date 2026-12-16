// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io;

use seq_marked::SeqMarked;

use crate::mvcc::ViewGet;
use crate::MapKey;

/// A view that owns its sequence boundary.
///
/// This trait provides writes to one key-value space without requiring a sequence
/// boundary for each operation.
///
/// Provides write operations:
/// - [`set`](Self::set) - Set or delete values
/// - [`fetch_and_set`](Self::fetch_and_set) - Atomically get old value and set new value, returning both
#[async_trait::async_trait]
pub trait ViewSet<K>: ViewGet<K>
where K: MapKey
{
    /// Fetch the current value of a key and set it to a new value atomically.
    ///
    /// Returns a tuple of (old_value, new_value) where:
    /// - `old_value` is the previous value (or `SeqMarked::new_not_found()` if key didn't exist)
    /// - `new_value` is the newly set value, or, for a delete, the tombstone the key ends up with
    ///
    /// Deleting a key whose current value is already a tombstone writes nothing, and returns that
    /// tombstone as both values. This includes a key that was never written, whose value is
    /// `SeqMarked::new_not_found()`, the tombstone with seq 0.
    ///
    /// This is useful for atomic get-then-set operations.
    async fn fetch_and_set(
        &mut self,
        key: K,
        value: Option<K::V>,
    ) -> Result<(SeqMarked<K::V>, SeqMarked<K::V>), io::Error> {
        let old_value = self.get(key.clone()).await?;

        // The key is already deleted, so a second tombstone would only add a redundant entry.
        //
        // Where a tombstone takes the current seq instead of allocating one, as `View` does by
        // default, the second tombstone also equals the first when no write allocated a seq in
        // between: deleting `k` twice writes `(k, tombstone(5))` twice. A writer that freezes its
        // writable level between the two deletes then holds this entry in two levels, and
        // `Table::compact()` panicked on such a pair before 0.5.1.
        if old_value.is_tombstone() && value.is_none() {
            return Ok((old_value.clone(), old_value));
        }

        let order_key = self.set(key, value.clone());
        let new_value = match value {
            Some(value) => order_key.map(|_| value),
            None => SeqMarked::new_tombstone(*order_key.internal_seq()),
        };
        Ok((old_value, new_value))
    }

    /// Set or delete a value.
    ///
    /// Returns the sequence marker of the newly set value.
    ///
    /// For atomic get-then-set operations, see [`fetch_and_set`](Self::fetch_and_set).
    fn set(&mut self, key: K, value: Option<K::V>) -> SeqMarked<()>;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;

    use seq_marked::SeqMarked;

    use super::*;
    use crate::MapKey;

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct TestKey(String);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TestValue(String);

    impl MapKey for TestKey {
        type V = TestValue;
    }

    fn key(s: &str) -> TestKey {
        TestKey(s.to_string())
    }
    fn value(s: &str) -> TestValue {
        TestValue(s.to_string())
    }

    // Mock implementation for testing
    struct MockView {
        data: BTreeMap<TestKey, SeqMarked<TestValue>>,
    }

    impl MockView {
        fn new() -> Self {
            let mut data = BTreeMap::new();
            data.insert(
                key("initial_key"),
                SeqMarked::new_normal(1, value("initial_value")),
            );

            Self { data }
        }

        async fn get(&self, key: TestKey) -> Result<SeqMarked<TestValue>, io::Error> {
            match self.data.get(&key) {
                Some(value) => Ok(value.clone()),
                None => Ok(SeqMarked::new_not_found()),
            }
        }
    }

    #[async_trait::async_trait]
    impl ViewGet<TestKey> for MockView {
        async fn get(&self, key: TestKey) -> Result<SeqMarked<TestValue>, io::Error> {
            MockView::get(self, key).await
        }
    }

    impl ViewSet<TestKey> for MockView {
        fn set(&mut self, key: TestKey, value: Option<TestValue>) -> SeqMarked<()> {
            match value {
                Some(v) => {
                    self.data.insert(key, SeqMarked::new_normal(2, v));
                    SeqMarked::new_normal(2, ())
                }
                None => {
                    self.data.insert(key, SeqMarked::new_tombstone(2));
                    SeqMarked::new_tombstone(2)
                }
            }
        }
    }

    #[tokio::test]
    async fn test_view_set_value() {
        let mut view = MockView::new();
        let order_key = view.set(key("new_key"), Some(value("new_value")));

        // Should return the order key
        assert_eq!(order_key, SeqMarked::new_normal(2, ()));

        // Verify the stored value
        let result = view.get(key("new_key")).await.unwrap();
        assert_eq!(result, SeqMarked::new_normal(2, value("new_value")));
    }

    #[tokio::test]
    async fn test_view_set_tombstone() {
        let mut view = MockView::new();
        let order_key = view.set(key("tombstone_key"), None);

        // Should return the order key for tombstone
        assert_eq!(order_key, SeqMarked::new_tombstone(2));

        // Verify the stored value
        let result = view.get(key("tombstone_key")).await.unwrap();
        assert_eq!(result, SeqMarked::new_tombstone(2));
    }

    #[tokio::test]
    async fn test_view_set_overwrite_existing() {
        let mut view = MockView::new();

        // Verify initial value
        let initial = view.get(key("initial_key")).await.unwrap();
        assert_eq!(initial, SeqMarked::new_normal(1, value("initial_value")));

        // Overwrite it
        let order_key = view.set(key("initial_key"), Some(value("updated_value")));

        // Should return the order key
        assert_eq!(order_key, SeqMarked::new_normal(2, ()));

        // Should see the new value
        let updated = view.get(key("initial_key")).await.unwrap();
        assert_eq!(updated, SeqMarked::new_normal(2, value("updated_value")));
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_nonexistent() {
        let mut view = MockView::new();

        let (old_value, new_value) = view
            .fetch_and_set(key("new_key"), Some(value("new_value")))
            .await
            .unwrap();

        // Should return not_found for old value
        assert_eq!(old_value, SeqMarked::new_not_found());
        // Should return the new value
        assert_eq!(new_value, SeqMarked::new_normal(2, value("new_value")));

        // Verify the value was actually set
        let current_value = view.get(key("new_key")).await.unwrap();
        assert_eq!(current_value, SeqMarked::new_normal(2, value("new_value")));
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_existing() {
        let mut view = MockView::new();

        let (old_value, new_value) = view
            .fetch_and_set(key("initial_key"), Some(value("updated_value")))
            .await
            .unwrap();

        // Should return the old value
        assert_eq!(old_value, SeqMarked::new_normal(1, value("initial_value")));
        // Should return the new value
        assert_eq!(new_value, SeqMarked::new_normal(2, value("updated_value")));

        // Verify the value was updated
        let current_value = view.get(key("initial_key")).await.unwrap();
        assert_eq!(
            current_value,
            SeqMarked::new_normal(2, value("updated_value"))
        );
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_tombstone() {
        let mut view = MockView::new();

        let (old_value, new_value) = view.fetch_and_set(key("initial_key"), None).await.unwrap();

        // Should return the old value
        assert_eq!(old_value, SeqMarked::new_normal(1, value("initial_value")));
        // Should return tombstone as new value
        assert_eq!(new_value, SeqMarked::new_tombstone(2));

        // Verify the value was deleted
        let current_value = view.get(key("initial_key")).await.unwrap();
        assert_eq!(current_value, SeqMarked::new_tombstone(2));
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_tombstone_to_value() {
        let mut view = MockView::new();

        // First delete the key
        view.set(key("initial_key"), None);

        let (old_value, new_value) = view
            .fetch_and_set(key("initial_key"), Some(value("resurrected")))
            .await
            .unwrap();

        // Should return the tombstone as old value
        assert_eq!(old_value, SeqMarked::new_tombstone(2));
        // Should return the new value
        assert_eq!(new_value, SeqMarked::new_normal(2, value("resurrected")));

        // Verify the value was resurrected
        let current_value = view.get(key("initial_key")).await.unwrap();
        assert_eq!(
            current_value,
            SeqMarked::new_normal(2, value("resurrected"))
        );
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_multiple_operations() {
        let mut view = MockView::new();

        // First operation on existing key
        let (old1, new1) = view
            .fetch_and_set(key("initial_key"), Some(value("version1")))
            .await
            .unwrap();
        assert_eq!(old1, SeqMarked::new_normal(1, value("initial_value")));
        assert_eq!(new1, SeqMarked::new_normal(2, value("version1")));

        // Second operation on the same key
        let (old2, new2) = view
            .fetch_and_set(key("initial_key"), Some(value("version2")))
            .await
            .unwrap();
        assert_eq!(old2, SeqMarked::new_normal(2, value("version1")));
        assert_eq!(new2, SeqMarked::new_normal(2, value("version2")));

        // Verify final state
        let current_value = view.get(key("initial_key")).await.unwrap();
        assert_eq!(current_value, SeqMarked::new_normal(2, value("version2")));
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_delete_nonexistent() {
        let mut view = MockView::new();

        // Try to delete a key that doesn't exist
        let (old_value, new_value) = view
            .fetch_and_set(key("nonexistent_key"), None)
            .await
            .unwrap();

        // Should return not_found for old value
        assert_eq!(old_value, SeqMarked::new_not_found());
        // Should return tombstone with seq 0 (no tombstone created)
        assert_eq!(new_value, SeqMarked::new_tombstone(0));

        // Verify the key still doesn't exist
        let current_value = view.get(key("nonexistent_key")).await.unwrap();
        assert_eq!(current_value, SeqMarked::new_not_found());

        // Verify no entry was created in the mock data
        assert!(!view.data.contains_key(&key("nonexistent_key")));
    }

    #[tokio::test]
    async fn test_view_set_fetch_and_set_delete_tombstone() {
        let mut view = MockView::new();
        view.data
            .insert(key("deleted_key"), SeqMarked::new_tombstone(1));

        // Delete a key whose latest value is already a tombstone
        let (old_value, new_value) = view.fetch_and_set(key("deleted_key"), None).await.unwrap();

        // Should return the existing tombstone as both values
        assert_eq!(old_value, SeqMarked::new_tombstone(1));
        assert_eq!(new_value, SeqMarked::new_tombstone(1));

        // Verify `set()` was not called: it would store `tombstone(2)`
        let current_value = view.get(key("deleted_key")).await.unwrap();
        assert_eq!(current_value, SeqMarked::new_tombstone(1));
    }
}
