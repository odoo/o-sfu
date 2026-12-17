use super::{Delivery, PacketLayerGate, RemoteSourceRegistration};

impl RemoteSourceRegistration {
    /// Returns the gate the source worker has not accepted yet.
    pub(crate) const fn pending_gate(&self) -> Option<PacketLayerGate> {
        match self.delivery {
            Delivery::Add { .. } | Delivery::Gate => Some(self.gate),
            Delivery::Done => None,
        }
    }
}
