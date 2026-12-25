//! Binds a Preview to the file states its caller has verified.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::{api::DocumentEvidence, canonical_value::digest_raw_bytes, contract::ContractFailure};

use super::{
    planner::{CanonicalOperation, CanonicalPlan, ManifestEntry, ResourceKind},
    proposal_stale,
    state::MutationStateStore,
};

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
    /// Expected files the server was not shown, because another one answers for them.
    pub(crate) unopened: &'a BTreeSet<PathBuf>,
}

/// The proof a guarded Preview carries as `source.guard`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PreviewGuard {
    pub(super) owner_generation: String,
    expected_targets: Vec<ExpectedTarget>,
}

impl PreviewGuard {
    /// Checks the plan against the request and the Documents its ranges come from, and keeps the
    /// targets the plan touches.
    pub(super) fn for_plan(
        request: GuardRequest<'_>,
        plan: &CanonicalPlan,
        edit: &Value,
        documents: &[DocumentEvidence],
    ) -> Result<Self, ContractFailure> {
        verify_plan(plan, request.expected)?;
        let touched = plan
            .before_manifest
            .iter()
            .map(|entry| &entry.path)
            .collect::<BTreeSet<_>>();
        let targets = request
            .expected
            .iter()
            .filter(|(path, _)| touched.contains(path));
        let opened = targets
            .clone()
            .filter(|(path, _)| !request.unopened.contains(*path));
        require_shown(edit, opened, documents)?;
        require_known_names(plan, edit, request.unopened)?;
        Ok(Self {
            owner_generation: request.owner_generation.to_owned(),
            expected_targets: targets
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
    let mut text_operations = BTreeMap::<&Path, Vec<&str>>::new();
    for operation in &plan.operations {
        if let CanonicalOperation::Text {
            path,
            before_digest,
            ..
        } = operation
        {
            text_operations.entry(path).or_default().push(before_digest);
        }
    }
    // The planner puts every touched path into the before-manifest; a stored plan may be altered.
    let touched = plan
        .before_manifest
        .iter()
        .chain(&plan.intended_manifest)
        .map(|entry| entry.path.as_path())
        .chain(text_operations.keys().copied())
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
        // A second operation on one file starts from the output of the first, while the server
        // computed the ranges of both on the bytes it was shown.
        let operations = text_operations.get(path).into_iter().flatten().copied();
        changed.extend(
            std::iter::once(entry.content_digest.as_deref())
                .chain(operations.map(Some))
                .find_map(|actual| changed_target(path, digest, actual)),
        );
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

/// Refuses when the server computed an edit without having been shown a target in its expected
/// state: the ranges are then of other bytes.
pub(crate) fn require_shown<'a>(
    edit: &Value,
    targets: impl IntoIterator<Item = (&'a PathBuf, &'a String)>,
    documents: &[DocumentEvidence],
) -> Result<(), ContractFailure> {
    let mut shown = BTreeMap::<PathBuf, Vec<&str>>::new();
    for document in documents {
        let path = Url::parse(&document.uri)
            .ok()
            .and_then(|uri| uri.to_file_path().ok())
            .and_then(|path| dunce::canonicalize(path).ok());
        if let Some(path) = path {
            shown.entry(path).or_default().push(&document.digest);
        }
    }
    let reasons = targets
        .into_iter()
        .filter_map(|(path, expected)| {
            let Some(digests) = shown.get(path) else {
                return Some(json!({
                    "code": "document_not_shown",
                    "message": "The server was not shown this Document.",
                    "path": path
                }));
            };
            let other = digests.iter().find(|digest| *digest != expected)?;
            Some(json!({
                "code": "document_changed",
                "message": "The server was shown this Document in another state.",
                "path": path,
                "expectedDigest": expected,
                "actualDigest": other
            }))
        })
        .collect::<Vec<_>>();
    if reasons.is_empty() {
        return Ok(());
    }
    Err(proposal_stale(
        edit,
        "The edit was not computed from the file states the caller verified.",
        reasons,
    ))
}

/// Refuses an edit of a file the server was not shown, unless it replaces what the edit also replaces
/// in a file that was: the server may have read other bytes than those the plan was made on.
fn require_known_names(
    plan: &CanonicalPlan,
    edit: &Value,
    unopened: &BTreeSet<PathBuf>,
) -> Result<(), ContractFailure> {
    let mut known = BTreeSet::new();
    let mut unproven = Vec::new();
    for operation in &plan.operations {
        let CanonicalOperation::Text {
            path,
            before_digest,
            edits,
            ..
        } = operation
        else {
            continue;
        };
        let bytes = std::fs::read(path).unwrap_or_default();
        let read = digest_raw_bytes(&bytes) == *before_digest;
        for edit in edits {
            let replaced = bytes
                .get(edit.start_byte as usize..edit.end_byte as usize)
                .filter(|replaced| read && !replaced.is_empty())
                .map(<[u8]>::to_vec);
            if unopened.contains(path) {
                unproven.push((path, replaced));
            } else {
                known.extend(replaced);
            }
        }
    }
    let reasons = unproven
        .into_iter()
        .filter(|(_, replaced)| {
            let replaced = replaced.as_ref();
            replaced.is_none_or(|replaced| !known.contains(replaced))
        })
        .map(|(path, _)| path)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|path| {
            json!({
                "code": "document_not_shown",
                "message": "Another server answers for this Document, and the edit replaces something else in it.",
                "path": path
            })
        })
        .collect::<Vec<_>>();
    if reasons.is_empty() {
        return Ok(());
    }
    Err(proposal_stale(
        edit,
        "The edit was not computed from the file states the caller verified.",
        reasons,
    ))
}

/// Refuses when the server proposed edits of its own during a guarded request, and discards their
/// Previews: nobody verified the files they touch.
pub(crate) fn refuse_server_edits(ledger: &[Value]) -> Result<(), ContractFailure> {
    if ledger.is_empty() {
        return Ok(());
    }
    let store = MutationStateStore::open();
    let mut paths = BTreeSet::new();
    let mut undiscarded = Vec::new();
    for id in ledger
        .iter()
        .filter_map(|entry| entry["previewId"].as_str())
    {
        let discarded = store
            .as_ref()
            .ok()
            .and_then(|store| store.discard_preview(id).ok());
        match discarded {
            Some(stored) => paths.extend(
                stored
                    .preview
                    .plan
                    .before_manifest
                    .into_iter()
                    .map(|entry| entry.path),
            ),
            None => undiscarded.push(id),
        }
    }
    Err(ContractFailure {
        exit_code: 6,
        category: "mutation",
        code: "server_edit_unguarded",
        message: "The server proposed edits of its own during the request.".to_owned(),
        stage: "validate_mutation",
        delivery: "not_applicable",
        retry: "never",
        data: json!({
            "edits": ledger.len(),
            "paths": paths,
            "undiscardedPreviewIds": undiscarded
        }),
    })
}

/// Refuses expected files that the server could not hold open together: an evicted one would not
/// have been shown to it.
pub(crate) fn require_open_limit(
    resource: &str,
    setting: &str,
    limit: u64,
    observed: u64,
) -> Result<(), ContractFailure> {
    if observed <= limit {
        return Ok(());
    }
    Err(ContractFailure {
        exit_code: 6,
        category: "mutation",
        code: "resource_limit_exceeded",
        message: "The server may not hold all expected files open at once.".to_owned(),
        stage: "validate_mutation",
        delivery: "not_applicable",
        retry: "after_change",
        data: json!({
            "resource": resource,
            "setting": setting,
            "limit": limit,
            "observed": observed
        }),
    })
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
