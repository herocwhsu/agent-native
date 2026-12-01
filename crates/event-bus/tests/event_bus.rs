use agent_core::{AgentEvent, AgentId, ExecutionId, FinishReason, OutputStream};
use agent_event_bus::EventBus;
use tokio::sync::{broadcast, mpsc};

fn started_event(exec_id: &str, agent_id: &str) -> AgentEvent {
    AgentEvent::Started {
        execution_id: ExecutionId::from(exec_id),
        agent_id: AgentId::new(agent_id),
    }
}

fn chunk_event(exec_id: &str, chunk: &str) -> AgentEvent {
    AgentEvent::OutputChunk {
        execution_id: ExecutionId::from(exec_id),
        stream: OutputStream::Stdout,
        chunk: chunk.to_owned(),
    }
}

fn completed_event(exec_id: &str) -> AgentEvent {
    AgentEvent::Completed {
        execution_id: ExecutionId::from(exec_id),
        finish_reason: FinishReason::Completed,
    }
}

#[tokio::test]
async fn new_clamps_zero_capacity_to_at_least_one() {
    let bus = EventBus::new(0);
    let mut rx = bus.subscribe();
    let event = started_event("exec-0", "agent-0");

    let count = bus.publish(event.clone());
    assert_eq!(count, 1);
    assert_eq!(rx.recv().await.unwrap(), event);
}

#[tokio::test]
async fn publish_with_zero_subscribers_returns_zero() {
    let bus = EventBus::new(8);
    assert_eq!(bus.subscriber_count(), 0);
    assert_eq!(bus.publish(started_event("exec-1", "agent-1")), 0);

    let rx = bus.subscribe();
    assert_eq!(bus.subscriber_count(), 1);
    drop(rx);

    assert_eq!(bus.subscriber_count(), 0);
    assert_eq!(bus.publish(completed_event("exec-1")), 0);
}

#[tokio::test]
async fn subscribe_and_fan_out_deliver_cloned_events_in_order() {
    let bus = EventBus::new(16);
    let bus_clone = bus.clone();

    let mut rx1 = bus.subscribe();
    let mut rx2 = bus.subscribe();
    let mut rx3 = bus_clone.subscribe();

    assert_eq!(bus.subscriber_count(), 3);
    assert_eq!(bus_clone.subscriber_count(), 3);

    let events = vec![
        started_event("exec-2", "agent-2"),
        chunk_event("exec-2", "hello "),
        chunk_event("exec-2", "world"),
        completed_event("exec-2"),
    ];

    for event in &events {
        assert_eq!(bus.publish(event.clone()), 3);
    }

    for expected in &events {
        assert_eq!(&rx1.recv().await.unwrap(), expected);
        assert_eq!(&rx2.recv().await.unwrap(), expected);
        assert_eq!(&rx3.recv().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn mpsc_bridge_forwards_all_events_and_exits_when_sender_drops() {
    let bus = EventBus::new(16);
    let mut sub = bus.subscribe();

    let (tx, rx) = mpsc::channel(8);
    let bridge_handle = bus.spawn_mpsc_bridge(rx);

    let events = vec![
        started_event("exec-3", "agent-3"),
        chunk_event("exec-3", "part-1"),
        chunk_event("exec-3", "part-2"),
        completed_event("exec-3"),
    ];

    for event in &events {
        tx.send(event.clone()).await.unwrap();
    }
    drop(tx);

    bridge_handle.await.unwrap();

    for expected in &events {
        assert_eq!(&sub.recv().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn mpsc_bridge_drains_cleanly_with_zero_subscribers() {
    let bus = EventBus::new(4);
    let (tx, rx) = mpsc::channel(4);
    let bridge_handle = bus.spawn_mpsc_bridge(rx);

    tx.send(started_event("exec-zero-sub", "agent-zero-sub"))
        .await
        .unwrap();
    drop(tx);

    bridge_handle.await.unwrap();
    assert_eq!(bus.subscriber_count(), 0);
}

#[tokio::test]
async fn slow_subscriber_lag_does_not_break_bus_or_other_subscribers() {
    let bus = EventBus::new(2);
    let mut slow_rx = bus.subscribe();
    let mut fast_rx = bus.subscribe();

    let events: Vec<AgentEvent> = (0..5)
        .map(|i| chunk_event("exec-4", &format!("msg-{i}")))
        .collect();

    for event in &events {
        assert_eq!(bus.publish(event.clone()), 2);
        assert_eq!(&fast_rx.recv().await.unwrap(), event);
    }

    assert_eq!(
        slow_rx.recv().await,
        Err(broadcast::error::RecvError::Lagged(3))
    );
    assert_eq!(slow_rx.recv().await.unwrap(), events[3]);
    assert_eq!(slow_rx.recv().await.unwrap(), events[4]);
}
