use std::collections::{BTreeMap, BTreeSet};

use o_sfu_model::UserId;
use o_sfu_transport::TransportMediaId;

use super::{PublishedSource, SourceKey, remove_from_index_set};
use crate::engine::source_model::{
    ActiveSpeakerGroup, ActiveSpeakerSourceRole, PublishedSourceId, SourceEncodingId, UserStreamId,
};

/// Committed sources of this room. `insert` and `remove` keep lookup indexes
/// in step with `records`.
#[derive(Debug)]
pub(in crate::engine) struct PublishedSources {
    /// Committed sources by id.
    records: BTreeMap<PublishedSourceId, PublishedSource>,
    /// Source id by owner and stream.
    id_by_key: BTreeMap<SourceKey, PublishedSourceId>,
    /// Source ids by owner.
    ids_by_owner: BTreeMap<UserId, BTreeSet<PublishedSourceId>>,
    /// Source id by producer media, for transport work with only transport
    /// ids.
    id_by_transport: BTreeMap<TransportMediaId, PublishedSourceId>,
    /// Next source id. No source id is reused in this room.
    next_id: u64,
    /// Next encoding id, shared across all sources in this room.
    next_encoding_id: u64,
}

impl Default for PublishedSources {
    fn default() -> Self {
        Self {
            records: BTreeMap::new(),
            id_by_key: BTreeMap::new(),
            ids_by_owner: BTreeMap::new(),
            id_by_transport: BTreeMap::new(),
            next_id: 1,
            next_encoding_id: 1,
        }
    }
}

impl PublishedSources {
    pub(super) fn allocate_id(&mut self) -> PublishedSourceId {
        PublishedSourceId::allocate(&mut self.next_id)
    }

    pub(super) fn allocate_encoding_id(&mut self) -> SourceEncodingId {
        SourceEncodingId::allocate(&mut self.next_encoding_id)
    }

    pub(super) fn publication_count(&self) -> usize {
        self.records.len()
    }

    /// Iterates committed sources in source-ID order.
    pub(in crate::engine) fn iter(&self) -> impl Iterator<Item = &PublishedSource> {
        self.records.values()
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut PublishedSource> {
        self.records.values_mut()
    }

    pub(in crate::engine) fn source(&self, id: PublishedSourceId) -> Option<&PublishedSource> {
        self.records.get(&id)
    }

    pub(super) fn source_mut(&mut self, id: PublishedSourceId) -> Option<&mut PublishedSource> {
        self.records.get_mut(&id)
    }

    pub(in crate::engine) fn source_for_transport(
        &self,
        media: TransportMediaId,
    ) -> Option<&PublishedSource> {
        self.source(*self.id_by_transport.get(&media)?)
    }

    pub(in crate::engine::room) fn id_for_owner_stream(
        &self,
        owner: &UserId,
        stream: &UserStreamId,
    ) -> Option<PublishedSourceId> {
        self.id_by_key.get(&SourceKey::new(owner, stream)).copied()
    }

    pub(super) fn owner_has_promotable_source_in_group(
        &self,
        owner: &UserId,
        group: ActiveSpeakerGroup,
    ) -> bool {
        self.ids_for_owner(owner)
            .filter_map(|id| self.source(id))
            .filter(|source| source.active)
            .map(|source| &source.descriptor)
            .any(|source| {
                source.policy().active_speaker().is_some_and(|policy| {
                    policy.group() == group && policy.role() == ActiveSpeakerSourceRole::Promotable
                })
            })
    }

    pub(super) fn insert(&mut self, source: PublishedSource) {
        let id = source.descriptor.source_id();
        let owner = source.descriptor.owner().user_id().clone();
        self.id_by_key
            .insert(SourceKey::new(&owner, source.descriptor.stream_id()), id);
        self.ids_by_owner.entry(owner).or_default().insert(id);
        self.id_by_transport
            .insert(source.transport.transport_media_id(), id);
        self.records.insert(id, source);
    }

    pub(super) fn ids_for_owner(
        &self,
        user: &UserId,
    ) -> impl Iterator<Item = PublishedSourceId> + '_ {
        self.ids_by_owner
            .get(user)
            .into_iter()
            .flat_map(|ids| ids.iter().copied())
    }

    pub(super) fn remove(&mut self, id: PublishedSourceId) -> Option<PublishedSource> {
        let source = self.records.remove(&id)?;
        let owner = source.descriptor.owner().user_id();
        self.id_by_key
            .remove(&SourceKey::new(owner, source.descriptor.stream_id()));
        remove_from_index_set(&mut self.ids_by_owner, owner, &id);
        self.id_by_transport
            .remove(&source.transport.transport_media_id());
        Some(source)
    }
}
