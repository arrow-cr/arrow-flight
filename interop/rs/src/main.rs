use std::io::Write;
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightClient, FlightData, FlightDescriptor, FlightEndpoint,
    FlightInfo, HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc,
    SchemaResult, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status, Streaming};

// ------------------------------------------------------------------
// Shared expected data definitions
// ------------------------------------------------------------------

const SAMPLE_IDS: [i64; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
const SAMPLE_VALS: [Option<f64>; 8] = [
    Some(1.5),
    None,
    Some(-3.25),
    Some(0.0),
    Some(42.125),
    None,
    Some(99.75),
    Some(-0.5),
];
const SAMPLE_FLAGS: [Option<bool>; 8] = [
    Some(true),
    Some(false),
    None,
    Some(true),
    Some(false),
    Some(true),
    None,
    Some(false),
];
const SAMPLE_LABELS: [Option<&str>; 8] = [
    Some(""),
    Some("hello"),
    None,
    Some("outline_string_over_12_bytes"),
    Some("twelve_chars"),
    Some("café 🚀"),
    Some("another_long_outline_payload_99"),
    None,
];

fn extract_str_at(arr: &ArrayRef, idx: usize) -> Option<String> {
    if arr.is_null(idx) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        Some(a.value(idx).to_string())
    } else if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
        Some(a.value(idx).to_string())
    } else {
        panic!("Expected Utf8 or Utf8View array, got {:?}", arr.data_type());
    }
}

// ------------------------------------------------------------------
// Direction 1: Rust arrow-flight FlightClient -> Live Crystal FlightServer
// ------------------------------------------------------------------

async fn run_client(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = format!("http://127.0.0.1:{port}");
    let channel = Channel::from_shared(endpoint)?.connect().await?;
    let mut client = FlightClient::new(channel);

    // 1. list_flights
    let flights: Vec<FlightInfo> = client
        .list_flights(Bytes::new())
        .await?
        .try_collect()
        .await?;
    let mut paths: Vec<Vec<String>> = flights
        .iter()
        .map(|fi| {
            fi.flight_descriptor
                .as_ref()
                .expect("flight_descriptor present")
                .path
                .clone()
        })
        .collect();
    paths.sort();
    assert_eq!(
        paths,
        vec![vec!["batch_1k".to_string()], vec!["sample".to_string()]],
        "list_flights paths mismatch"
    );
    for fi in &flights {
        let sch = fi.clone().try_decode_schema()?;
        assert_eq!(sch.fields().len(), 4, "list_flights schema field count");
    }

    // 2. get_flight_info (PATH & CMD)
    let sample_info = client
        .get_flight_info(FlightDescriptor::new_path(vec!["sample".to_string()]))
        .await?;
    let sample_schema = sample_info.clone().try_decode_schema()?;
    assert_eq!(
        sample_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", "val", "flag", "label"]
    );
    assert_eq!(sample_info.endpoint.len(), 1);

    let sql_info = client
        .get_flight_info(FlightDescriptor::new_cmd(
            b"SELECT id, val, flag, label FROM sample WHERE id <= 4 ORDER BY id ASC".to_vec(),
        ))
        .await?;
    assert_eq!(sql_info.endpoint.len(), 1);
    let sql_ticket = sql_info.endpoint[0]
        .ticket
        .clone()
        .expect("sql ticket present");
    let sql_batches: Vec<RecordBatch> = client.do_get(sql_ticket).await?.try_collect().await?;
    let sql_rows: usize = sql_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(sql_rows, 4, "SQL do_get row count");

    // 3. get_schema (PATH & CMD)
    let gs_sample = client
        .get_schema(FlightDescriptor::new_path(vec!["sample".to_string()]))
        .await?;
    assert_eq!(gs_sample.fields().len(), 4);
    assert_eq!(gs_sample.field(0).name(), "id");
    assert_eq!(gs_sample.field(0).data_type(), &DataType::Int64);
    assert_eq!(gs_sample.field(1).name(), "val");
    assert_eq!(gs_sample.field(1).data_type(), &DataType::Float64);
    assert!(gs_sample.field(1).is_nullable());
    assert_eq!(gs_sample.field(2).name(), "flag");
    assert_eq!(gs_sample.field(2).data_type(), &DataType::Boolean);
    assert_eq!(gs_sample.field(3).name(), "label");
    assert!(matches!(
        gs_sample.field(3).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ));

    let gs_1k = client
        .get_schema(FlightDescriptor::new_path(vec!["batch_1k".to_string()]))
        .await?;
    assert_eq!(
        gs_1k
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["row_id", "metric", "active", "tag"]
    );

    // 4. do_get on sample (verify exact rows, null counts, values, sums)
    let sample_ticket = sample_info.endpoint[0]
        .ticket
        .clone()
        .expect("sample ticket");
    let sample_batches: Vec<RecordBatch> =
        client.do_get(sample_ticket).await?.try_collect().await?;
    let mut row_idx = 0usize;
    let mut id_sum = 0i64;
    let mut val_sum = 0.0f64;
    let mut val_nulls = 0usize;
    let mut flag_nulls = 0usize;
    let mut label_nulls = 0usize;

    for batch in &sample_batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id Int64Array");
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("val Float64Array");
        let flags = batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("flag BooleanArray");
        let labels = batch.column(3);

        val_nulls += vals.null_count();
        flag_nulls += flags.null_count();
        label_nulls += labels.null_count();

        for i in 0..batch.num_rows() {
            assert_eq!(ids.value(i), SAMPLE_IDS[row_idx], "sample id[{row_idx}]");
            id_sum += ids.value(i);

            match SAMPLE_VALS[row_idx] {
                None => assert!(vals.is_null(i), "sample val[{row_idx}] null"),
                Some(exp) => {
                    assert!(!vals.is_null(i), "sample val[{row_idx}] valid");
                    assert!((vals.value(i) - exp).abs() < 1e-12);
                    val_sum += vals.value(i);
                }
            }
            match SAMPLE_FLAGS[row_idx] {
                None => assert!(flags.is_null(i), "sample flag[{row_idx}] null"),
                Some(exp) => {
                    assert!(!flags.is_null(i), "sample flag[{row_idx}] valid");
                    assert_eq!(flags.value(i), exp);
                }
            }
            let got_label = extract_str_at(labels, i);
            assert_eq!(
                got_label.as_deref(),
                SAMPLE_LABELS[row_idx],
                "sample label[{row_idx}]"
            );
            row_idx += 1;
        }
    }
    assert_eq!(row_idx, 8, "sample total rows");
    assert_eq!(id_sum, 36, "sample id_sum");
    assert!((val_sum - 139.625).abs() < 1e-12, "sample val_sum");
    assert_eq!(val_nulls, 2, "sample val null_count");
    assert_eq!(flag_nulls, 2, "sample flag null_count");
    assert_eq!(label_nulls, 2, "sample label null_count");

    // 5. do_get on batch_1k (1,000 rows)
    let info_1k = client
        .get_flight_info(FlightDescriptor::new_path(vec!["batch_1k".to_string()]))
        .await?;
    let ticket_1k = info_1k.endpoint[0].ticket.clone().expect("1k ticket");
    let batches_1k: Vec<RecordBatch> = client.do_get(ticket_1k).await?.try_collect().await?;
    let mut seen_1k = 0usize;
    let mut sum_id_1k = 0i64;
    let mut sum_metric_1k = 0.0f64;
    let mut nulls_metric_1k = 0usize;
    let mut nulls_active_1k = 0usize;
    let mut nulls_tag_1k = 0usize;
    let mut exp_metric_sum = 0.0f64;

    for batch in &batches_1k {
        let row_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("row_id Int64Array");
        let metrics = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("metric Float64Array");
        let actives = batch
            .column(2)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("active BooleanArray");
        let tags = batch.column(3);

        nulls_metric_1k += metrics.null_count();
        nulls_active_1k += actives.null_count();
        nulls_tag_1k += tags.null_count();

        for i in 0..batch.num_rows() {
            let r = seen_1k;
            assert_eq!(row_ids.value(i), r as i64, "1k row_id[{r}]");
            sum_id_1k += row_ids.value(i);

            if r % 10 == 0 {
                assert!(metrics.is_null(i), "1k metric[{r}] null");
            } else {
                let exp = (r as f64) * 0.5;
                assert!(!metrics.is_null(i), "1k metric[{r}] valid");
                assert!((metrics.value(i) - exp).abs() < 1e-12);
                sum_metric_1k += metrics.value(i);
                exp_metric_sum += exp;
            }
            if r % 7 == 0 {
                assert!(actives.is_null(i), "1k active[{r}] null");
            } else {
                assert!(!actives.is_null(i));
                assert_eq!(actives.value(i), r % 2 == 0, "1k active[{r}]");
            }
            let got_tag = extract_str_at(tags, i);
            if r % 11 == 0 {
                assert!(got_tag.is_none(), "1k tag[{r}] null");
            } else {
                let exp = if r % 2 == 0 {
                    format!("k_{r}")
                } else {
                    format!("long_flight_tag_payload_row_{r}")
                };
                assert_eq!(got_tag.as_deref(), Some(exp.as_str()), "1k tag[{r}]");
            }
            seen_1k += 1;
        }
    }
    assert_eq!(seen_1k, 1000, "1k total rows");
    assert_eq!(sum_id_1k, 499_500, "1k row_id sum");
    assert!((sum_metric_1k - exp_metric_sum).abs() < 1e-9, "1k metric sum");
    assert_eq!(nulls_metric_1k, 100, "1k metric null_count");
    assert_eq!(nulls_active_1k, 143, "1k active null_count");
    assert_eq!(nulls_tag_1k, 91, "1k tag null_count");

    // 6. do_put: stream RecordBatch from Rust into Crystal
    let put_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Float64, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("note", DataType::Utf8, true),
        Field::new("view_note", DataType::Utf8View, true),
    ]));
    let put_batch = RecordBatch::try_new(
        put_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])) as ArrayRef,
            Arc::new(Float64Array::from(vec![
                Some(1.25),
                None,
                Some(3.75),
                Some(4.5),
                None,
                Some(10.5),
            ])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
                Some(false),
                Some(true),
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("r0"),
                Some("rust_put_outline_string_1"),
                None,
                Some("r3"),
                Some("café"),
                Some("rust_put_outline_string_5"),
            ])) as ArrayRef,
            Arc::new(StringViewArray::from(vec![
                Some("v0"),
                None,
                Some("rust_utf8view_outline_value_2"),
                Some("v3"),
                Some("rust_utf8view_outline_value_4"),
                Some("v5"),
            ])) as ArrayRef,
        ],
    )?;

    let put_desc = FlightDescriptor::new_path(vec!["rust_uploaded".to_string()]);
    let flight_data_stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(put_desc))
        .with_schema(put_schema)
        .build(futures::stream::iter(vec![Ok(put_batch)]));
    let put_results: Vec<PutResult> = client
        .do_put(flight_data_stream)
        .await?
        .try_collect()
        .await?;
    assert_eq!(put_results.len(), 1, "do_put result count");
    assert_eq!(
        std::str::from_utf8(&put_results[0].app_metadata)?,
        "rows=6",
        "do_put app_metadata"
    );

    // 7. do_action (built-in health + custom echo)
    let health_res: Vec<Bytes> = client
        .do_action(Action::new("health", ""))
        .await?
        .try_collect()
        .await?;
    assert_eq!(health_res.len(), 1);
    assert_eq!(&health_res[0][..], b"ok");

    let echo_res: Vec<Bytes> = client
        .do_action(Action::new("echo", "arrow-flight-58"))
        .await?
        .try_collect()
        .await?;
    assert_eq!(echo_res.len(), 1);
    assert_eq!(&echo_res[0][..], b"echo:arrow-flight-58");

    println!("RUST_CLIENT_OK");
    Ok(())
}

// ------------------------------------------------------------------
// Direction 2: Live Rust arrow-flight gRPC Server -> Crystal FlightClient
// ------------------------------------------------------------------

fn rust_dataset_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("view_text", DataType::Utf8View, true),
    ]))
}

fn rust_dataset_batch() -> RecordBatch {
    RecordBatch::try_new(
        rust_dataset_schema(),
        vec![
            Arc::new(Int64Array::from(SAMPLE_IDS.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(SAMPLE_VALS.to_vec())) as ArrayRef,
            Arc::new(BooleanArray::from(SAMPLE_FLAGS.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(SAMPLE_LABELS.to_vec())) as ArrayRef,
            Arc::new(StringViewArray::from(SAMPLE_LABELS.to_vec())) as ArrayRef,
        ],
    )
    .expect("rust_dataset_batch")
}

fn rust_1k_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("row_id", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("label", DataType::Utf8View, true),
    ]))
}

fn rust_1k_batches() -> Vec<RecordBatch> {
    let schema = rust_1k_schema();
    // Emit two 500-row batches to exercise multi-batch Flight streaming
    (0..2)
        .map(|chunk| {
            let start = chunk * 500;
            let end = start + 500;
            let ids: Vec<i64> = (start..end).map(|i| i as i64).collect();
            let vals: Vec<Option<f64>> = (start..end)
                .map(|i| if i % 10 == 0 { None } else { Some((i as f64) * 0.25) })
                .collect();
            let flags: Vec<Option<bool>> = (start..end)
                .map(|i| if i % 7 == 0 { None } else { Some(i % 2 == 0) })
                .collect();
            let labels: Vec<Option<String>> = (start..end)
                .map(|i| {
                    if i % 11 == 0 {
                        None
                    } else if i % 2 == 0 {
                        Some(format!("r_{i}"))
                    } else {
                        Some(format!("rust_server_outline_utf8view_row_{i}"))
                    }
                })
                .collect();
            let label_refs: Vec<Option<&str>> = labels.iter().map(|o| o.as_deref()).collect();

            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(Float64Array::from(vals)) as ArrayRef,
                    Arc::new(BooleanArray::from(flags)) as ArrayRef,
                    Arc::new(StringViewArray::from(label_refs)) as ArrayRef,
                ],
            )
            .expect("rust_1k_batch")
        })
        .collect()
}

#[derive(Clone)]
struct InteropFlightService {
    location_uri: String,
    last_put_stats: Arc<Mutex<String>>,
}

impl InteropFlightService {
    fn new(location_uri: String) -> Self {
        Self {
            location_uri,
            last_put_stats: Arc::new(Mutex::new(String::new())),
        }
    }

    fn schema_for_descriptor(&self, desc: &FlightDescriptor) -> Result<(Arc<Schema>, String), Status> {
        let name = if !desc.path.is_empty() {
            desc.path.join(".")
        } else {
            String::from_utf8_lossy(&desc.cmd).to_string()
        };
        match name.as_str() {
            "rust_dataset" => Ok((rust_dataset_schema(), "ticket:rust_dataset".to_string())),
            "rust_1k" => Ok((rust_1k_schema(), "ticket:rust_1k".to_string())),
            other => Err(Status::not_found(format!("Unknown dataset: {other}"))),
        }
    }

    fn make_flight_info(&self, desc: FlightDescriptor) -> Result<FlightInfo, Status> {
        let (schema, ticket) = self.schema_for_descriptor(&desc)?;
        let endpoint = FlightEndpoint::new()
            .with_ticket(Ticket::new(ticket))
            .with_location(&self.location_uri);
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_descriptor(desc)
            .with_endpoint(endpoint);
        Ok(info)
    }
}

#[tonic::async_trait]
impl FlightService for InteropFlightService {
    type HandshakeStream = BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let resp = HandshakeResponse {
            protocol_version: 0,
            payload: Bytes::from_static(b"ok"),
        };
        Ok(Response::new(futures::stream::iter(vec![Ok(resp)]).boxed()))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let infos = vec![
            self.make_flight_info(FlightDescriptor::new_path(vec!["rust_1k".to_string()]))?,
            self.make_flight_info(FlightDescriptor::new_path(vec!["rust_dataset".to_string()]))?,
        ];
        Ok(Response::new(
            futures::stream::iter(infos.into_iter().map(Ok)).boxed(),
        ))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let info = self.make_flight_info(request.into_inner())?;
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let (schema, _) = self.schema_for_descriptor(&request.into_inner())?;
        let options = IpcWriteOptions::default();
        let res: SchemaResult = SchemaAsIpc::new(&schema, &options)
            .try_into()
            .map_err(|e: arrow_schema::ArrowError| Status::internal(e.to_string()))?;
        Ok(Response::new(res))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket_str = String::from_utf8_lossy(&request.into_inner().ticket).to_string();
        let (schema, batches) = match ticket_str.as_str() {
            "ticket:rust_dataset" => (rust_dataset_schema(), vec![rust_dataset_batch()]),
            "ticket:rust_1k" => (rust_1k_schema(), rust_1k_batches()),
            other => return Err(Status::not_found(format!("Unknown ticket: {other}"))),
        };

        let flight_data = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(futures::stream::iter(batches.into_iter().map(Ok)))
            .map_err(|e| Status::internal(e.to_string()));
        Ok(Response::new(flight_data.boxed()))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let stream = FlightRecordBatchStream::new_from_flight_data(
            request.into_inner().map_err(FlightError::from),
        );
        let batches: Vec<RecordBatch> = stream
            .try_collect()
            .await
            .map_err(|e| Status::invalid_argument(format!("Failed to decode DoPut stream: {e}")))?;

        let mut total_rows = 0usize;
        let mut id_sum = 0i64;
        let mut val_sum = 0.0f64;
        let mut total_nulls = 0usize;

        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| Status::invalid_argument("col 0 not Int64"))?;
            let vals = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| Status::invalid_argument("col 1 not Float64"))?;
            let flags = batch
                .column(2)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| Status::invalid_argument("col 2 not Boolean"))?;
            let notes = batch.column(3);

            total_nulls += vals.null_count() + flags.null_count() + notes.null_count();

            for i in 0..batch.num_rows() {
                let r = total_rows;
                let id = ids.value(i);
                id_sum += id;
                if !vals.is_null(i) {
                    val_sum += vals.value(i);
                }
                // Verify expected Crystal DoPut values
                let exp_id = ((r + 1) * 100) as i64;
                if id != exp_id {
                    return Err(Status::invalid_argument(format!(
                        "Row {r} id mismatch: expected {exp_id}, got {id}"
                    )));
                }
                if r % 3 == 0 {
                    if !vals.is_null(i) {
                        return Err(Status::invalid_argument(format!("Row {r} val expected null")));
                    }
                } else {
                    let exp_val = (r as f64) * 1.5;
                    if vals.is_null(i) || (vals.value(i) - exp_val).abs() > 1e-12 {
                        return Err(Status::invalid_argument(format!(
                            "Row {r} val mismatch: expected {exp_val}"
                        )));
                    }
                }
                let got_note = extract_str_at(notes, i);
                if r % 4 == 0 {
                    if got_note.is_some() {
                        return Err(Status::invalid_argument(format!("Row {r} note expected null")));
                    }
                } else {
                    let exp_note = if r % 2 == 0 {
                        format!("c_{r}")
                    } else {
                        format!("crystal_put_outline_payload_{r}")
                    };
                    if got_note.as_deref() != Some(exp_note.as_str()) {
                        return Err(Status::invalid_argument(format!(
                            "Row {r} note mismatch: expected {exp_note:?}, got {got_note:?}"
                        )));
                    }
                }
                total_rows += 1;
            }
        }

        let summary = format!(
            "verified:rows={total_rows},id_sum={id_sum},val_sum={val_sum:.2},nulls={total_nulls}"
        );
        {
            let mut guard = self.last_put_stats.lock().unwrap();
            *guard = summary.clone();
        }

        let result = PutResult {
            app_metadata: Bytes::from(summary),
        };
        Ok(Response::new(futures::stream::iter(vec![Ok(result)]).boxed()))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let action = request.into_inner();
        let body = match action.r#type.as_str() {
            "ping" => {
                let s = String::from_utf8_lossy(&action.body);
                Bytes::from(format!("rust-pong:{s}"))
            }
            "put_stats" => {
                let guard = self.last_put_stats.lock().unwrap();
                Bytes::from(guard.clone())
            }
            other => return Err(Status::unimplemented(format!("Unknown action: {other}"))),
        };
        let res = arrow_flight::Result { body };
        Ok(Response::new(futures::stream::iter(vec![Ok(res)]).boxed()))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let actions = vec![
            ActionType {
                r#type: "ping".to_string(),
                description: "Echo pong".to_string(),
            },
            ActionType {
                r#type: "put_stats".to_string(),
                description: "Return last DoPut verification stats".to_string(),
            },
        ];
        Ok(Response::new(
            futures::stream::iter(actions.into_iter().map(Ok)).boxed(),
        ))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }
}

async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let uri = format!("grpc://127.0.0.1:{port}");
    let service = InteropFlightService::new(uri);

    println!("READY {port}");
    std::io::stdout().flush()?;

    Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: {} <client <port> | serve>", args[0]);
        std::process::exit(2);
    }
    match args[1].as_str() {
        "client" => {
            if args.len() < 3 {
                eprintln!("Missing port");
                std::process::exit(2);
            }
            let port: u16 = args[2].parse()?;
            run_client(port).await?;
        }
        "serve" => {
            run_server().await?;
        }
        other => {
            eprintln!("Unknown subcommand: {other}");
            std::process::exit(2);
        }
    }
    Ok(())
}
