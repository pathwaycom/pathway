// Copyright © 2026 Pathway

use std::io::{Error as IoError, ErrorKind};
use std::time::Duration;

use opendal::layers::RetryLayer;
use opendal::options::{ListOptions, WriteOptions};
use opendal::raw::oio::{Delete, List, Read, ReadStream, Write};
use opendal::raw::{OpDelete, OpList, OpRead, OpWrite, Service};
use opendal::services::Azblob;
use opendal::{BytesRange, Executor, HttpTransporter, Operator};
use opendal_executor_tokio::TokioExecutor;
use opendal_http_transport_reqwest::ReqwestTransport;
use tokio::runtime::Runtime as TokioRuntime;

use crate::async_runtime::create_async_tokio_runtime;
use crate::persistence::backends::PersistenceBackend;
use crate::persistence::Error;

use super::{BackendPutFuture, BackgroundObjectUploader};

const DEFAULT_CONTENT_TYPE: &str = "application/x-binary";

#[allow(clippy::module_name_repetitions)]
pub struct AzureKVStorage {
    root_path: String,
    // Use the raw service: Operator normalizes repeated slashes and whitespace,
    // but those characters are significant in existing Azure checkpoint names.
    store: Operator,
    runtime: TokioRuntime,
    background_uploader: BackgroundObjectUploader,
}

impl std::fmt::Debug for AzureKVStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureKVStorage")
            .field("root_path", &self.root_path)
            .finish_non_exhaustive()
    }
}

impl AzureKVStorage {
    pub fn new(
        root_path: &str,
        account: &str,
        container: &str,
        account_key: &str,
    ) -> Result<Self, Error> {
        if root_path.is_empty()
            || root_path.starts_with('/')
            || root_path.split('/').any(|part| matches!(part, "." | ".."))
        {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "Azure persistence requires a nonempty relative root path without dot segments",
            )
            .into());
        }
        let root_path = if root_path.ends_with('/') {
            root_path.to_owned()
        } else {
            format!("{root_path}/")
        };
        let store = Self::create_store(account, container, account_key)?;
        let uploader_runtime = create_async_tokio_runtime()?;
        let uploader_root_path = root_path.clone();
        // Each runtime owns its HTTP pool, including its connection-driving tasks.
        let uploader_store = Self::create_store(account, container, account_key)?;
        let upload_object = move |key: String, value: Vec<u8>| {
            let path = format!("{uploader_root_path}{key}");
            uploader_runtime.block_on(async {
                let service = uploader_store.service();
                let options = WriteOptions {
                    content_type: Some(DEFAULT_CONTENT_TYPE.to_owned()),
                    ..Default::default()
                };
                let (options, _) = OpWrite::from_options(&service.capability(), options)?;
                let mut writer = service.write(uploader_store.context(), &path, options)?;
                writer.write(value.into()).await?;
                writer.close().await?;
                Ok(())
            })
        };

        Ok(Self {
            root_path,
            store,
            runtime: create_async_tokio_runtime()?,
            background_uploader: BackgroundObjectUploader::new(upload_object),
        })
    }

    fn create_store(
        account: &str,
        container: &str,
        account_key: &str,
    ) -> Result<Operator, opendal::Error> {
        let http_client = reqwest::Client::builder()
            .tls_backend_rustls()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|error| {
                opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "could not create Azure HTTP client",
                )
                .set_source(error)
            })?;
        let builder = Azblob::default()
            .endpoint(&format!("https://{account}.blob.core.windows.net"))
            .container(container)
            .account_name(account)
            .account_key(account_key);
        let store = Operator::new(builder)?.layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(200))
                .with_max_times(8)
                .with_jitter(),
        );
        let transport = HttpTransporter::new(ReqwestTransport::new(http_client));
        let context = store
            .base_context()
            .with_http_transport(transport)
            .with_executor(Executor::with(TokioExecutor::default()));
        Ok(store.with_context(context))
    }
}

impl PersistenceBackend for AzureKVStorage {
    fn list_keys(&self) -> Result<Vec<String>, Error> {
        self.runtime.block_on(async {
            let mut result = Vec::new();
            // The lister follows continuation tokens until every page is read.
            let service = self.store.service();
            let options = OpList::from_options(
                &service.capability(),
                ListOptions {
                    recursive: true,
                    ..Default::default()
                },
            )?;
            let mut blobs = service.list(self.store.context(), &self.root_path, options)?;
            while let Some(blob) = blobs.next().await? {
                let key = blob.path().strip_prefix(&self.root_path).ok_or_else(|| {
                    IoError::new(
                        ErrorKind::InvalidData,
                        "Azure returned a blob outside the requested prefix",
                    )
                })?;
                result.push(key.to_owned());
            }
            Ok(result)
        })
    }

    fn get_value(&self, key: &str) -> Result<Vec<u8>, Error> {
        let path = format!("{}{key}", self.root_path);
        self.runtime.block_on(async {
            let reader =
                self.store
                    .service()
                    .read(self.store.context(), &path, OpRead::default())?;
            let (_, mut stream) = reader.open(BytesRange::default()).await?;
            Ok(stream.read_all().await?.to_vec())
        })
    }

    fn put_value(&self, key: &str, value: Vec<u8>) -> BackendPutFuture {
        self.background_uploader
            .upload_object(key.to_string(), value)
    }

    fn remove_key(&self, key: &str) -> Result<(), Error> {
        let path = format!("{}{key}", self.root_path);
        self.runtime.block_on(async {
            let mut deleter = self.store.service().delete(self.store.context())?;
            deleter.delete(&path, OpDelete::default()).await?;
            deleter.close().await?;
            Ok(())
        })
    }
}
