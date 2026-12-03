pub(in crate::engine) use super::turn::SourcePolicyTransaction;
use crate::engine::room::Room;

impl SourcePolicyTransaction {
    pub(in crate::engine) async fn execute(self, room: &Room) {
        self.commit(room).await;
    }
}
