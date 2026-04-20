use std::ops::Deref;

#[derive(Debug, Clone, PartialEq, Hash, Eq)]
pub struct ListKey(pub String);

impl Deref for ListKey {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
