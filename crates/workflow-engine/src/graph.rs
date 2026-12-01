use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use agent_core::AgentId;
use context_manager::ContextManager;
use petgraph::algo::toposort;
use petgraph::stable_graph::{NodeIndex, StableDiGraph};
use petgraph::visit::{Bfs, Dfs, Reversed};
use serde::{Deserialize, Serialize};
use state_store::NodeId;

use crate::error::WorkflowError;
use crate::retry::RetryPolicy;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowNodeSpec {
    pub node_id: NodeId,
    pub agent_id: AgentId,
    pub prompt_template: String,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub input_keys: Vec<String>,
    #[serde(default)]
    pub output_key: Option<String>,
    #[serde(default)]
    pub retry_policy: Option<RetryPolicy>,
    #[serde(default)]
    pub timeout: Option<Duration>,
    #[serde(default)]
    pub metadata: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowEdge {
    pub from: NodeId,
    pub to: NodeId,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowGraph {
    pub name: String,
    pub nodes: Vec<WorkflowNodeSpec>,
    #[serde(default)]
    pub edges: Vec<WorkflowEdge>,
}

fn is_valid_node_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn is_valid_output_key(key: &str) -> bool {
    !key.is_empty()
        && !key.starts_with("nodes.")
        && key
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

type BuiltGraph<'a> = (
    StableDiGraph<&'a NodeId, ()>,
    HashMap<&'a NodeId, NodeIndex>,
);

impl WorkflowGraph {
    fn build_petgraph(&self) -> Result<BuiltGraph<'_>, WorkflowError> {
        let mut pg = StableDiGraph::new();
        let mut index_map = HashMap::with_capacity(self.nodes.len());

        for node in &self.nodes {
            if index_map.contains_key(&node.node_id) {
                return Err(WorkflowError::InvalidGraph(format!(
                    "duplicate node_id '{}'",
                    node.node_id
                )));
            }
            let idx = pg.add_node(&node.node_id);
            index_map.insert(&node.node_id, idx);
        }

        let mut seen_edges = HashSet::with_capacity(self.edges.len());
        for edge in &self.edges {
            if edge.from == edge.to {
                return Err(WorkflowError::InvalidGraph(format!(
                    "self-loop on node '{}'",
                    edge.from
                )));
            }
            let from_idx = *index_map.get(&edge.from).ok_or_else(|| {
                WorkflowError::InvalidGraph(format!("edge references unknown node '{}'", edge.from))
            })?;
            let to_idx = *index_map.get(&edge.to).ok_or_else(|| {
                WorkflowError::InvalidGraph(format!("edge references unknown node '{}'", edge.to))
            })?;
            if !seen_edges.insert((&edge.from, &edge.to)) {
                return Err(WorkflowError::InvalidGraph(format!(
                    "duplicate edge '{}' -> '{}'",
                    edge.from, edge.to
                )));
            }
            pg.add_edge(from_idx, to_idx, ());
        }

        Ok((pg, index_map))
    }

    pub fn validate(&self) -> Result<(), WorkflowError> {
        if self.nodes.is_empty() {
            return Err(WorkflowError::InvalidGraph(
                "workflow graph must contain at least one node".into(),
            ));
        }

        let mut seen_outputs = HashSet::new();
        let mut producer_keys: HashMap<String, &NodeId> = HashMap::new();

        for node in &self.nodes {
            if !is_valid_node_id(node.node_id.as_str()) {
                return Err(WorkflowError::InvalidGraph(format!(
                    "invalid node_id '{}': must be non-empty [A-Za-z0-9_-]",
                    node.node_id
                )));
            }
            if node.agent_id.as_str().trim().is_empty() {
                return Err(WorkflowError::InvalidGraph(format!(
                    "node '{}' has empty agent_id",
                    node.node_id
                )));
            }
            if let Some(policy) = &node.retry_policy {
                policy.validate()?;
            }
            if let Some(out_key) = &node.output_key {
                if !is_valid_output_key(out_key) {
                    return Err(WorkflowError::InvalidGraph(format!(
                        "node '{}' has invalid output_key '{}'",
                        node.node_id, out_key
                    )));
                }
                if !seen_outputs.insert(out_key.as_str()) {
                    return Err(WorkflowError::InvalidGraph(format!(
                        "duplicate output_key '{}'",
                        out_key
                    )));
                }
                producer_keys.insert(out_key.clone(), &node.node_id);
            }
            producer_keys.insert(format!("nodes.{}", node.node_id), &node.node_id);

            let placeholders = ContextManager::extract_placeholders(&node.prompt_template)?;
            let declared_inputs: HashSet<&str> =
                node.input_keys.iter().map(String::as_str).collect();
            for placeholder in placeholders {
                if !declared_inputs.contains(placeholder.as_str()) {
                    return Err(WorkflowError::InvalidGraph(format!(
                        "node '{}' prompt placeholder '{}' is missing from input_keys",
                        node.node_id, placeholder
                    )));
                }
            }
        }

        let (pg, index_map) = self.build_petgraph()?;
        if toposort(&pg, None).is_err() {
            return Err(WorkflowError::InvalidGraph(
                "workflow graph contains a cycle".into(),
            ));
        }

        let reversed = Reversed(&pg);
        for node in &self.nodes {
            let start_idx = index_map[&node.node_id];
            let mut ancestors = HashSet::new();
            let mut dfs = Dfs::new(reversed, start_idx);
            while let Some(idx) = dfs.next(reversed) {
                if idx != start_idx {
                    ancestors.insert(pg[idx]);
                }
            }

            let own_node_prefix = format!("nodes.{}", node.node_id);
            for key in &node.input_keys {
                if key == &own_node_prefix || node.output_key.as_deref() == Some(key.as_str()) {
                    return Err(WorkflowError::InvalidGraph(format!(
                        "node '{}' cannot depend on its own output key '{}'",
                        node.node_id, key
                    )));
                }
                if let Some(&producer_id) = producer_keys.get(key.as_str()) {
                    if !ancestors.contains(producer_id) {
                        return Err(WorkflowError::InvalidGraph(format!(
                            "node '{}' input_key '{}' is produced by non-ancestor '{}'",
                            node.node_id, key, producer_id
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    pub fn topological_order(&self) -> Result<Vec<NodeId>, WorkflowError> {
        self.validate()?;
        let (pg, _) = self.build_petgraph()?;
        let sorted = toposort(&pg, None)
            .map_err(|_| WorkflowError::InvalidGraph("workflow graph contains a cycle".into()))?;
        Ok(sorted.into_iter().map(|idx| pg[idx].clone()).collect())
    }

    pub fn ready_nodes(
        &self,
        completed: &HashSet<NodeId>,
        in_flight: &HashSet<NodeId>,
        terminal_non_ok: &HashSet<NodeId>,
    ) -> Vec<NodeId> {
        let mut predecessors: HashMap<&NodeId, Vec<&NodeId>> =
            HashMap::with_capacity(self.nodes.len());
        for node in &self.nodes {
            predecessors.insert(&node.node_id, Vec::new());
        }
        for edge in &self.edges {
            if let Some(preds) = predecessors.get_mut(&edge.to) {
                preds.push(&edge.from);
            }
        }

        self.nodes
            .iter()
            .filter(|node| {
                let id = &node.node_id;
                !completed.contains(id)
                    && !in_flight.contains(id)
                    && !terminal_non_ok.contains(id)
                    && predecessors
                        .get(id)
                        .is_some_and(|preds| preds.iter().all(|p| completed.contains(*p)))
            })
            .map(|node| node.node_id.clone())
            .collect()
    }

    pub fn descendants(&self, root: &NodeId) -> Vec<NodeId> {
        let Ok((pg, index_map)) = self.build_petgraph() else {
            return Vec::new();
        };
        let Some(&root_idx) = index_map.get(root) else {
            return Vec::new();
        };
        let mut result = Vec::new();
        let mut bfs = Bfs::new(&pg, root_idx);
        while let Some(idx) = bfs.next(&pg) {
            if idx != root_idx {
                result.push(pg[idx].clone());
            }
        }
        result
    }
}
