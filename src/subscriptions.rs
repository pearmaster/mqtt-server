//! Per-connection MQTT topic-filter trie used to enrich outbound `PUBLISH`
//! packets with the matching MQTT v5 Subscription Identifier(s).

use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct SubscriptionTrie {
    root: TrieNode,
}

#[derive(Debug, Default)]
struct TrieNode {
    /// Literal (non-wildcard) level -> child.
    children: HashMap<String, TrieNode>,
    /// `+` (single-level wildcard) child.
    plus: Option<Box<TrieNode>>,
    /// Subscription id for a filter ending in `#` at this node (matches this
    /// level and everything below it).
    hash_id: Option<usize>,
    /// Subscription id for a filter that terminates exactly at this node.
    terminal_id: Option<usize>,
}

impl TrieNode {
    fn is_empty(&self) -> bool {
        self.children.is_empty()
            && self.plus.is_none()
            && self.hash_id.is_none()
            && self.terminal_id.is_none()
    }
}

fn split_first(path: &str) -> (&str, Option<&str>) {
    match path.split_once('/') {
        Some((level, rest)) => (level, Some(rest)),
        None => (path, None),
    }
}

impl SubscriptionTrie {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `filter -> id`. A filter subscribed without a Subscription
    /// Identifier (`id: None`) has nothing to contribute to enrichment, so
    /// it's simply not stored.
    pub fn insert(&mut self, filter: &str, id: Option<usize>) {
        let Some(id) = id else { return };
        Self::insert_rec(&mut self.root, filter, id);
    }

    fn insert_rec(node: &mut TrieNode, path: &str, id: usize) {
        let (level, rest) = split_first(path);
        if level == "#" {
            node.hash_id = Some(id);
            return;
        }
        let child: &mut TrieNode = if level == "+" {
            node.plus.get_or_insert_with(Box::default)
        } else {
            node.children.entry(level.to_string()).or_default()
        };
        match rest {
            Some(rest) => Self::insert_rec(child, rest, id),
            None => child.terminal_id = Some(id),
        }
    }

    /// Removes whatever subscription id was recorded for this exact filter,
    /// pruning now-empty trie nodes along the way.
    pub fn remove(&mut self, filter: &str) {
        Self::remove_rec(&mut self.root, filter);
    }

    fn remove_rec(node: &mut TrieNode, path: &str) {
        let (level, rest) = split_first(path);
        if level == "#" {
            node.hash_id = None;
            return;
        }
        if level == "+" {
            let Some(plus) = node.plus.as_mut() else {
                return;
            };
            match rest {
                Some(rest) => Self::remove_rec(plus, rest),
                None => plus.terminal_id = None,
            }
            if plus.is_empty() {
                node.plus = None;
            }
            return;
        }
        let Some(child) = node.children.get_mut(level) else {
            return;
        };
        match rest {
            Some(rest) => Self::remove_rec(child, rest),
            None => child.terminal_id = None,
        }
        if child.is_empty() {
            node.children.remove(level);
        }
    }

    /// Returns every subscription id whose filter matches `topic`, walking
    /// the trie once (O(topic depth)) rather than re-testing every stored
    /// filter individually.
    pub fn match_topic(&self, topic: &str) -> Vec<usize> {
        let mut ids = Vec::new();
        Self::walk(&self.root, Some(topic), &mut ids);
        ids
    }

    fn walk(node: &TrieNode, path: Option<&str>, out: &mut Vec<usize>) {
        // A `#` here matches this node's position and everything below it,
        // regardless of how many levels of the topic remain.
        if let Some(id) = node.hash_id {
            out.push(id);
        }
        match path {
            None => {
                if let Some(id) = node.terminal_id {
                    out.push(id);
                }
            }
            Some(path) => {
                let (level, rest) = split_first(path);
                if let Some(child) = node.children.get(level) {
                    Self::walk(child, rest, out);
                }
                if let Some(plus) = &node.plus {
                    Self::walk(plus, rest, out);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted(mut ids: Vec<usize>) -> Vec<usize> {
        ids.sort_unstable();
        ids
    }

    #[test]
    fn literal_filter_matches_exact_topic_only() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/b", Some(1));

        assert_eq!(trie.match_topic("a/b"), vec![1]);
        assert!(trie.match_topic("a/c").is_empty());
        assert!(trie.match_topic("a").is_empty());
        assert!(trie.match_topic("a/b/c").is_empty());
    }

    #[test]
    fn plus_wildcard_matches_exactly_one_level() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/+", Some(2));

        assert_eq!(trie.match_topic("a/b"), vec![2]);
        assert_eq!(trie.match_topic("a/anything"), vec![2]);
        assert!(trie.match_topic("a").is_empty());
        assert!(trie.match_topic("a/b/c").is_empty());
    }

    #[test]
    fn hash_wildcard_matches_own_level_and_everything_below() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/#", Some(3));

        assert_eq!(trie.match_topic("a"), vec![3]);
        assert_eq!(trie.match_topic("a/b"), vec![3]);
        assert_eq!(trie.match_topic("a/b/c"), vec![3]);
        assert!(trie.match_topic("x").is_empty());
    }

    #[test]
    fn bare_hash_matches_everything() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("#", Some(4));

        assert_eq!(trie.match_topic("a"), vec![4]);
        assert_eq!(trie.match_topic("a/b/c"), vec![4]);
    }

    #[test]
    fn overlapping_filters_all_contribute_their_ids() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("home/kitchen/temp", Some(20));
        trie.insert("home/+/temp", Some(10));
        trie.insert("home/#", Some(30));
        trie.insert("+/+/+", Some(40));

        assert_eq!(
            sorted(trie.match_topic("home/kitchen/temp")),
            vec![10, 20, 30, 40]
        );
        // Only the wildcards match a different room.
        assert_eq!(sorted(trie.match_topic("home/office/temp")), vec![10, 30, 40]);
    }

    #[test]
    fn subscribing_without_an_id_contributes_nothing() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/b", None);

        assert!(trie.match_topic("a/b").is_empty());
    }

    #[test]
    fn unsubscribe_removes_only_that_filters_id() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("home/kitchen/temp", Some(20));
        trie.insert("home/+/temp", Some(10));
        trie.insert("home/#", Some(30));

        trie.remove("home/kitchen/temp");

        assert_eq!(sorted(trie.match_topic("home/kitchen/temp")), vec![10, 30]);
    }

    #[test]
    fn resubscribing_the_same_filter_replaces_its_id() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/b", Some(1));
        trie.insert("a/b", Some(2));

        assert_eq!(trie.match_topic("a/b"), vec![2]);
    }

    #[test]
    fn removing_unknown_filter_is_a_harmless_no_op() {
        let mut trie = SubscriptionTrie::new();
        trie.insert("a/b", Some(1));

        trie.remove("never/subscribed");

        assert_eq!(trie.match_topic("a/b"), vec![1]);
    }
}
