use std::collections::BTreeSet;
use std::sync::Arc;

use agent_core::mock::MockAgentAdapter;
use agent_core::{AgentAdapter, AgentError, AgentId};
use agent_registry::{AgentRegistry, CapabilityFilter};

fn mock_adapter(
    id: &str,
    name: &str,
    streaming: bool,
    cancellation: bool,
    tools: bool,
    tags: &[&str],
) -> Arc<dyn AgentAdapter> {
    Arc::new(
        MockAgentAdapter::new(id)
            .with_name(name)
            .with_supports_streaming(streaming)
            .with_supports_cancellation(cancellation)
            .with_supports_tools(tools)
            .with_tags(tags.iter().copied()),
    )
}

#[test]
fn register_succeeds_for_new_and_rejects_duplicate() {
    let registry = AgentRegistry::new();
    let first = mock_adapter("agent-1", "first", true, true, false, &["fast"]);
    let duplicate = mock_adapter("agent-1", "duplicate", false, false, true, &["slow"]);

    assert!(registry.register(Arc::clone(&first)).is_ok());

    let err = registry
        .register(duplicate)
        .expect_err("duplicate registration must fail");
    assert!(matches!(err, AgentError::InvalidRequest(_)));

    let stored = registry
        .get(&AgentId::new("agent-1"))
        .expect("original adapter must remain registered");
    assert!(Arc::ptr_eq(&stored, &first));
    assert_eq!(stored.capabilities().name, "first");
}

#[test]
fn upsert_inserts_new_and_replaces_existing() {
    let registry = AgentRegistry::new();
    let id = AgentId::new("agent-upsert");
    let v1 = mock_adapter("agent-upsert", "v1", false, false, false, &["v1"]);
    let v2 = mock_adapter("agent-upsert", "v2", true, true, true, &["v2"]);

    registry.upsert(Arc::clone(&v1));
    let fetched_v1 = registry.get(&id).expect("upsert should insert new adapter");
    assert!(Arc::ptr_eq(&fetched_v1, &v1));
    assert_eq!(fetched_v1.capabilities().name, "v1");

    registry.upsert(Arc::clone(&v2));
    let fetched_v2 = registry
        .get(&id)
        .expect("upsert should replace existing adapter");
    assert!(Arc::ptr_eq(&fetched_v2, &v2));
    assert_eq!(fetched_v2.capabilities().name, "v2");
    assert_eq!(registry.list_capabilities().len(), 1);
}

#[test]
fn get_returns_adapter_or_not_found() {
    let registry = AgentRegistry::new();
    let missing = registry.get(&AgentId::new("missing"));
    assert!(matches!(missing, Err(AgentError::NotFound(_))));

    let adapter = mock_adapter("present", "present-name", true, false, true, &[]);
    registry.register(Arc::clone(&adapter)).unwrap();

    let found = registry
        .get(&AgentId::new("present"))
        .expect("registered adapter should be found");
    assert!(Arc::ptr_eq(&found, &adapter));
}

#[test]
fn unregister_removes_and_returns_adapter_or_not_found() {
    let registry = AgentRegistry::new();
    let id = AgentId::new("agent-rm");

    assert!(matches!(
        registry.unregister(&id),
        Err(AgentError::NotFound(_))
    ));

    let adapter = mock_adapter("agent-rm", "removable", true, true, false, &[]);
    registry.register(Arc::clone(&adapter)).unwrap();

    let removed = registry
        .unregister(&id)
        .expect("unregister should return removed adapter");
    assert!(Arc::ptr_eq(&removed, &adapter));

    assert!(matches!(registry.get(&id), Err(AgentError::NotFound(_))));
    assert!(matches!(
        registry.unregister(&id),
        Err(AgentError::NotFound(_))
    ));
    assert!(registry.list_capabilities().is_empty());

    registry
        .register(Arc::clone(&adapter))
        .expect("re-registering after unregister should succeed");
}

#[test]
fn list_capabilities_returns_all_registered() {
    let registry = AgentRegistry::new();
    assert!(registry.list_capabilities().is_empty());

    let a1 = mock_adapter("a1", "One", true, false, false, &["t1"]);
    let a2 = mock_adapter("a2", "Two", false, true, true, &["t2"]);
    let a3 = mock_adapter("a3", "Three", true, true, true, &[]);

    let expected = vec![a1.capabilities(), a2.capabilities(), a3.capabilities()];
    registry.register(a1).unwrap();
    registry.register(a2).unwrap();
    registry.register(a3).unwrap();

    let mut actual = registry.list_capabilities();
    actual.sort_by(|x, y| x.agent_id.as_str().cmp(y.agent_id.as_str()));
    assert_eq!(actual, expected);
}

#[test]
fn find_matching_filters_all_combinations() {
    let registry = AgentRegistry::new();
    let mut specs = Vec::new();

    for has_alpha in [false, true] {
        for streaming in [false, true] {
            for cancellation in [false, true] {
                for tools in [false, true] {
                    let id = format!(
                        "a-{}-{}-{}-{}",
                        has_alpha as u8, streaming as u8, cancellation as u8, tools as u8
                    );
                    let tags: Vec<&str> = if has_alpha {
                        vec!["alpha", "shared"]
                    } else {
                        vec!["beta"]
                    };
                    let adapter = mock_adapter(&id, &id, streaming, cancellation, tools, &tags);
                    registry.register(adapter).unwrap();
                    specs.push((id, has_alpha, streaming, cancellation, tools));
                }
            }
        }
    }

    for tag_filter in [None, Some("alpha"), Some("beta"), Some("nonexistent")] {
        for requires_streaming in [false, true] {
            for requires_cancellation in [false, true] {
                for requires_tools in [false, true] {
                    let filter = CapabilityFilter {
                        tag: tag_filter.map(str::to_owned),
                        requires_streaming,
                        requires_cancellation,
                        requires_tools,
                    };

                    let expected_ids: BTreeSet<String> = specs
                        .iter()
                        .filter(|(_, has_alpha, streaming, cancellation, tools)| {
                            let tag_ok = match tag_filter {
                                None => true,
                                Some("alpha") => *has_alpha,
                                Some("beta") => !*has_alpha,
                                Some(_) => false,
                            };
                            tag_ok
                                && (!requires_streaming || *streaming)
                                && (!requires_cancellation || *cancellation)
                                && (!requires_tools || *tools)
                        })
                        .map(|(id, ..)| id.clone())
                        .collect();

                    let actual_ids: BTreeSet<String> = registry
                        .find_matching(&filter)
                        .into_iter()
                        .map(|caps| caps.agent_id.0)
                        .collect();

                    assert_eq!(actual_ids, expected_ids, "mismatch for filter {filter:?}");
                }
            }
        }
    }
}

#[test]
fn clone_shares_state_across_concurrent_os_threads() {
    let registry = AgentRegistry::new();
    let clone = registry.clone();

    let writer_count = 8;
    let per_writer = 25;

    std::thread::scope(|scope| {
        for w in 0..writer_count {
            let reg = registry.clone();
            scope.spawn(move || {
                for i in 0..per_writer {
                    let id = format!("thread-{w}-{i}");
                    let adapter = mock_adapter(&id, &id, i % 2 == 0, true, false, &["threaded"]);
                    reg.register(adapter).unwrap();
                    if i % 5 == 0 {
                        let replacement =
                            mock_adapter(&id, "replaced", true, true, true, &["threaded"]);
                        reg.upsert(replacement);
                    }
                }
            });
        }

        for _ in 0..4 {
            let reg = clone.clone();
            scope.spawn(move || {
                let filter = CapabilityFilter {
                    tag: Some("threaded".into()),
                    requires_streaming: true,
                    ..CapabilityFilter::default()
                };
                for _ in 0..50 {
                    let all = reg.list_capabilities();
                    let matched = reg.find_matching(&filter);
                    assert!(all.len() <= writer_count * per_writer);
                    assert!(matched
                        .iter()
                        .all(|c| c.supports_streaming && c.tags.iter().any(|t| t == "threaded")));
                }
            });
        }
    });

    assert_eq!(clone.list_capabilities().len(), writer_count * per_writer);
    let replaced = clone.get(&AgentId::new("thread-0-0")).unwrap();
    assert_eq!(replaced.capabilities().name, "replaced");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn works_safely_with_concurrent_tokio_tasks() {
    let registry = AgentRegistry::new();
    let observer = registry.clone();

    let mut handles = Vec::new();
    for task_idx in 0..16usize {
        let reg = registry.clone();
        handles.push(tokio::spawn(async move {
            let id = format!("task-{task_idx}");
            let adapter = mock_adapter(&id, &id, true, task_idx % 2 == 0, false, &["async"]);
            reg.register(adapter).unwrap();
            tokio::task::yield_now().await;

            let fetched = reg.get(&AgentId::new(&id)).unwrap();
            assert_eq!(fetched.capabilities().agent_id.as_str(), id);

            let caps = reg.find_matching(&CapabilityFilter {
                tag: Some("async".into()),
                requires_streaming: true,
                requires_cancellation: true,
                requires_tools: false,
            });
            assert!(caps.iter().all(|c| c.supports_cancellation));

            if task_idx % 4 == 0 {
                let removed = reg.unregister(&AgentId::new(&id)).unwrap();
                assert_eq!(removed.capabilities().agent_id.as_str(), id);
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    assert_eq!(observer.list_capabilities().len(), 12);
}
