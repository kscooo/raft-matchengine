use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, Error, GetOptions, ObjectStore, PutMode, PutOptions, UpdateVersion,
};

use crate::config::GroupId;

const INDEX: Attribute = Attribute::Metadata(std::borrow::Cow::Borrowed("log-index"));

#[derive(Clone, Debug)]
pub struct S3Snapshots {
    client: Arc<AmazonS3>,
    prefix: Path,
    pub(crate) poll_interval: Duration,
}

pub(crate) struct Published {
    pub index: u64,
    pub e_tag: String,
}

impl S3Snapshots {
    pub fn from_env(bucket: &str, prefix: &str) -> Result<Self> {
        Self::new(AmazonS3Builder::from_env().with_bucket_name(bucket), prefix)
    }

    pub fn new(builder: AmazonS3Builder, prefix: &str) -> Result<Self> {
        let prefix = Path::parse(prefix)?;
        ensure!(
            !prefix.as_ref().is_empty(),
            "a dedicated S3 cluster prefix is required"
        );
        let builder = builder.with_conditional_put(S3ConditionalPut::ETagMatch);
        Ok(Self {
            client: Arc::new(builder.build()?),
            prefix,
            poll_interval: Duration::from_secs(5),
        })
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval.max(Duration::from_millis(50));
        self
    }

    fn path(&self, group_id: GroupId) -> Path {
        self.prefix.child(format!("market-{group_id}.snapshot"))
    }

    pub(crate) async fn latest(&self, group_id: GroupId) -> Result<Option<Published>> {
        let options = GetOptions {
            head: true,
            ..Default::default()
        };
        let found = match self.client.get_opts(&self.path(group_id), options).await {
            Err(Error::NotFound { .. }) => return Ok(None),
            found => found?,
        };
        let index = found.attributes.get(&INDEX);
        Ok(Some(Published {
            index: index.context("S3 snapshot without a log index")?.parse()?,
            e_tag: found.meta.e_tag.context("S3 snapshot without an ETag")?,
        }))
    }

    pub(crate) async fn download(&self, group_id: GroupId, found: &Published) -> Result<Bytes> {
        let options = GetOptions {
            if_match: Some(found.e_tag.clone()),
            ..Default::default()
        };
        let object = self.client.get_opts(&self.path(group_id), options).await?;
        Ok(object.bytes().await?)
    }

    pub(crate) async fn publish(&self, group_id: GroupId, index: u64, data: Bytes) -> Result<()> {
        let mode = match self.latest(group_id).await? {
            None => PutMode::Create,
            Some(latest) if latest.index >= index => {
                if latest.index > index {
                    let newer = latest.index;
                    tracing::warn!(group_id, index, newer, "S3 holds a newer snapshot");
                }
                return Ok(());
            }
            Some(latest) => PutMode::Update(UpdateVersion {
                e_tag: Some(latest.e_tag),
                version: None,
            }),
        };
        let options = PutOptions {
            mode,
            attributes: Attributes::from_iter([(INDEX, index.to_string())]),
            ..Default::default()
        };
        let path = self.path(group_id);
        self.client.put_opts(&path, data.into(), options).await?;
        Ok(())
    }
}
