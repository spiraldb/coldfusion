// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Open a Parquet file for reuse across scans.

use std::sync::Arc;

use arrow_schema_reader::Schema as ReaderSchema;
use arrow_schema_reader::ffi::FFI_ArrowSchema as ReaderFFIArrowSchema;
use datafusion::arrow::array::ffi::FFI_ArrowSchema;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use parquet_reader::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use vortex::error::{VortexResult, vortex_err};
use vortex::layout::LayoutReaderRef;
use vortex::scan::DataSourceRef;
use vortex_parquet::file::FileHandle;
use vortex_parquet::layout::ParquetField;
use vortex_parquet::{ParquetFormat, file_metadata};

pub(super) struct ParquetFile {
    pub reader: LayoutReaderRef,
    pub source: DataSourceRef,
    pub schema: SchemaRef,
}

impl ParquetFile {
    pub async fn open(format: &ParquetFormat, handle: FileHandle) -> VortexResult<Self> {
        let opened = format.open_file(handle.clone()).await?;
        let mut context = None;
        for layout in opened.layout.depth_first_traversal() {
            let layout = layout?;
            if let Some(field) = layout.as_opt::<ParquetField>() {
                context = Some(field.data().ctx.clone());
                break;
            }
        }
        let (metadata, schema) = if let Some(context) = context {
            (
                context.metadata.clone(),
                import_schema(context.arrow_metadata.schema())?,
            )
        } else {
            // If the file has no column chunks, the layout has no footer metadata.
            let metadata = file_metadata(&handle).await?;
            let arrow =
                ArrowReaderMetadata::try_new(metadata.clone(), ArrowReaderOptions::default())
                    .map_err(|error| vortex_err!("Parquet schema conversion failed: {error}"))?;
            (metadata, import_schema(arrow.schema())?)
        };
        let source = format.open_data_source_with_metadata(handle, metadata)?;
        Ok(Self {
            reader: opened.reader,
            source,
            schema: Arc::new(schema),
        })
    }
}

fn import_schema(schema: &ReaderSchema) -> VortexResult<Schema> {
    let mut schema = ReaderFFIArrowSchema::try_from(schema)
        .map_err(|error| vortex_err!("Arrow schema export failed: {error}"))?;
    // SAFETY: The two versions use the ArrowSchema ABI. The import moves ownership
    // and removes the release callback from the source.
    let schema = unsafe { FFI_ArrowSchema::from_raw((&raw mut schema).cast()) };
    Ok(Schema::try_from(&schema)?)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::error::Error;
    use std::fs::File;
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use vortex::VortexSessionDefault;
    use vortex::session::VortexSession;
    use vortex_parquet::ParquetFormat;
    use vortex_parquet::file::{file_handle, local_filesystem};

    use super::ParquetFile;

    #[tokio::test]
    async fn empty_parquet_preserves_footer_field_metadata() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("empty.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, true).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_owned(),
                "7".to_owned(),
            )])),
        ]));
        ArrowWriter::try_new(File::create(&path)?, schema.clone(), None)?.close()?;
        let session = VortexSession::default();
        let fs = local_filesystem(&session);
        let handle = file_handle(path.to_str().unwrap(), fs.as_ref(), &session).await?;
        let file = ParquetFile::open(&ParquetFormat::new(), handle).await?;
        assert_eq!(file.schema, schema);
        assert_eq!(file.reader.row_count(), 0);
        Ok(())
    }
}
