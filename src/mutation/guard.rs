//! Binds a Preview to the file states its caller has verified.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::contract::ContractFailure;

use super::planner::{CanonicalOperation, CanonicalPlan, ManifestEntry, ResourceKind};

/// A file state the caller has verified: an edit may touch only these.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExpectedTarget {
    /// Absolute, or relative to the workspace.
    pub path: PathBuf,
    /// `sha256:<64 hex>` of the raw bytes.
    pub digest: String,
}

/// Expected digests by canonical path.
pub(crate) type ExpectedDigests = BTreeMap<PathBuf, String>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct GuardRequest<'a> {
    pub(crate) owner_generation: &'a str,
    pub(crate) expected: &'a ExpectedDigests,
}

/// The proof a guarded Preview carries as `source.guard`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PreviewGuard {
    pub(super) owner_generation: String,
    expected_targets: Vec<ExpectedTarget>,
}

impl PreviewGuard {
    /// Checks the plan against the request, and keeps the targets the plan touches.
    pub(super) fn for_plan(
        request: GuardRequest<'_>,
        plan: &CanonicalPlan,
    ) -> Result<Self, ContractFailure> {
        verify_plan(plan, request.expected)?;
        let touched = plan
            .before_manifest
            .iter()
            .map(|entry| &entry.path)
            .collect::<BTreeSet<_>>();
        Ok(Self {
            owner_generation: request.owner_generation.to_owned(),
            expected_targets: request
                .expected
                .iter()
                .filter(|(path, _)| touched.contains(path))
                .map(|(path, digest)| ExpectedTarget {
                    path: path.clone(),
                    digest: digest.clone(),
                })
                .collect(),
        })
    }

    /// `None` for a Preview without a guard. A guard that cannot be read proves nothing.
    pub(super) fn recorded(
        preview_id: &str,
        source: &Value,
    ) -> Result<Option<Self>, ContractFailure> {
        source
            .get("guard")
            .map(|guard| Self::deserialize(guard).map_err(|_| preview_unguarded(preview_id)))
            .transpose()
    }

    pub(super) fn verify_recorded_plan(&self, plan: &CanonicalPlan) -> Result<(), ContractFailure> {
        let expected = self
            .expected_targets
            .iter()
            .map(|target| (target.path.clone(), target.digest.clone()))
            .collect();
        verify_plan(plan, &expected)
    }
}

fn verify_plan(plan: &CanonicalPlan, expected: &ExpectedDigests) -> Result<(), ContractFailure> {
    let before = plan
        .before_manifest
        .iter()
        .map(|entry| (entry.path.as_path(), entry))
        .collect::<BTreeMap<_, _>>();
    // The planner puts every touched path into the before-manifest; a stored plan may be altered.
    let touched = plan
        .before_manifest
        .iter()
        .chain(&plan.intended_manifest)
        .map(|entry| entry.path.as_path())
        .chain(plan.operations.iter().filter_map(|operation| {
            if let CanonicalOperation::Text { path, .. } = operation {
                Some(path.as_path())
            } else {
                None
            }
        }))
        .collect::<BTreeSet<_>>();
    let is_file =
        |entry: &&&ManifestEntry| entry.exists && entry.resource_kind == ResourceKind::File;
    let mut unexpected = Vec::new();
    let mut changed = Vec::new();
    for path in touched {
        let entry = before.get(path).filter(is_file);
        let (Some(entry), Some(digest)) = (entry, expected.get(path)) else {
            unexpected.push(path);
            continue;
        };
        changed.extend(changed_target(
            path,
            digest,
            entry.content_digest.as_deref(),
        ));
    }
    let unsupported = plan
        .operations
        .iter()
        .filter(|operation| !matches!(operation, CanonicalOperation::Text { .. }))
        .collect::<Vec<_>>();
    if unexpected.is_empty() && changed.is_empty() && unsupported.is_empty() {
        return Ok(());
    }
    Err(unexpected_target(&unexpected, &changed, &unsupported))
}

/// Refuses when a Document was read, or shown to the server, in another state than expected.
/// `None` stands for a Document whose state is not known.
pub(crate) fn require_observed<'a>(
    expected: &ExpectedDigests,
    observed: impl IntoIterator<Item = (&'a Path, Option<&'a str>)>,
) -> Result<(), ContractFailure> {
    let mut unexpected = Vec::new();
    let mut changed = Vec::new();
    for (path, actual) in observed {
        match expected.get(path) {
            Some(digest) => changed.extend(changed_target(path, digest, actual)),
            None => unexpected.push(path),
        }
    }
    if unexpected.is_empty() && changed.is_empty() {
        return Ok(());
    }
    Err(unexpected_target(&unexpected, &changed, &[]))
}

pub(crate) fn missing_targets(missing: &[&ExpectedTarget]) -> ContractFailure {
    let changed = missing
        .iter()
        .filter_map(|target| changed_target(&target.path, &target.digest, None))
        .collect::<Vec<_>>();
    unexpected_target(&[], &changed, &[])
}

fn changed_target(path: &Path, expected: &str, actual: Option<&str>) -> Option<Value> {
    (actual != Some(expected)).then(|| {
        json!({
            "path": path.to_string_lossy(),
            "expectedDigest": expected,
            "actualDigest": actual
        })
    })
}

fn unexpected_target(
    unexpected: &[&Path],
    changed: &[Value],
    unsupported: &[&CanonicalOperation],
) -> ContractFailure {
    ContractFailure {
        exit_code: 6,
        category: "mutation",
        code: "unexpected_target",
        message: "The edit is not limited to the file states the caller verified.".to_owned(),
        stage: "validate_mutation",
        delivery: "not_applicable",
        retry: "after_change",
        data: json!({
            "unexpected": unexpected,
            "changed": changed,
            "unsupported": unsupported
        }),
    }
}

pub(super) fn preview_unguarded(preview_id: &str) -> ContractFailure {
    ContractFailure {
        exit_code: 6,
        category: "mutation",
        code: "preview_unguarded",
        message: "The Preview does not record the file states its caller verified.".to_owned(),
        stage: "validate_mutation",
        delivery: "not_applicable",
        retry: "never",
        data: json!({"previewId": preview_id}),
    }
}
