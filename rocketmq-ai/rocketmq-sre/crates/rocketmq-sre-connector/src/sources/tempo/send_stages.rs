// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_sre_contracts::{CoverageStatus, EvidenceExposure, Sensitivity};
use serde_json::{Value, json};

use super::{TempoSource, bounded_future, bounded_response, parse_json, require_label, validate_identifier};
use crate::{ConnectorError, read_gateway::ReadContext, sources::SourceOutput};

const MAX_TRACES: usize = 8;
const MAX_SPANS: usize = 32;

impl TempoSource {
    pub(crate) async fn send_stages(&self, context: &ReadContext<'_>, topic: &str, max_rows: usize, max_bytes: usize) -> Result<SourceOutput, ConnectorError> {
        let base = self.base_url.as_ref().ok_or_else(|| ConnectorError::source("Tempo source is not configured"))?;
        require_label(&self.label_allowlist, "rocketmq.cluster")?;
        require_label(&self.label_allowlist, "topic")?;
        validate_identifier(context.external_cluster, "cluster")?;
        validate_identifier(topic,"topic")?;
        if topic == "other" || max_rows==0 {
            return Err(ConnectorError::source("exact-topic send stage query is unavailable"));
        }
        let tenant=context.tenant_id.to_string();
        let query=format!(r#"{{ resource.rocketmq.sre.tenant = "{tenant}" && resource.rocketmq.cluster = "{}" && span:name = "rocketmq.send.stage" && span.rocketmq.send.topic = "{topic}" }} | select(resource.rocketmq.sre.tenant, resource.rocketmq.cluster, span.rocketmq.send.topic, span.rocketmq.send.stage, span.rocketmq.send.root_sampling_ppm, span.rocketmq.send.outcome, span:parentID)"#,context.external_cluster);
        let span_limit=max_rows.min(MAX_SPANS);
        let trace_limit=span_limit.min(MAX_TRACES);
        let url=base.join("api/search").map_err(ConnectorError::configuration_source)?;
        let request=self.client.get(url).header("X-Scope-OrgID",&tenant).query(&[
            ("q",query),("start",context.time_range_start.timestamp().to_string()),
            ("end",context.time_range_end.timestamp().saturating_add(1).to_string()),
            ("limit",trace_limit.to_string()),("spss",span_limit.to_string())]);
        let response=bounded_future(context.deadline,context.cancel,async {request.send().await.map_err(ConnectorError::source_error)}).await?;
        if response.status()!=reqwest::StatusCode::OK {return Err(ConnectorError::source("Tempo stage search was unsuccessful"));}
        let body=bounded_response(response,max_bytes,context.deadline,context.cancel).await?;
        let data=parse_json(&body)?;
        let empty=Vec::new();
        let traces=match data.get("traces") {
            Some(v)=>v.as_array().ok_or_else(malformed)?,
            None if data["metrics"].is_object()=>&empty,
            None=>return Err(malformed())
        };
        if traces.len()>trace_limit {return Err(malformed());}
        let mut rows=Vec::new();
        let mut seen=BTreeSet::new();
        let mut clipped=traces.len()==trace_limit || data["metrics"]["completedJobs"]!=data["metrics"]["totalJobs"];
        for (trace_index,trace) in traces.iter().enumerate(){
            let id=trace["traceID"].as_str().filter(|s|valid_id(s,32)).ok_or_else(malformed)?;
            if !seen.insert(id){return Err(malformed());}
            let set=&trace["spanSet"];
            let spans=set["spans"].as_array().ok_or_else(malformed)?;
            if spans.len()>span_limit {return Err(malformed());}
            clipped|=set["matched"].as_u64().is_none_or(|n|n>spans.len() as u64);
            let mut scoped=BTreeMap::new();
            for span in spans {
                let get=|name:&str| span["attributes"].as_array()?.iter().find(|attr|attr["key"]==name).map(|v|&v["value"]);
                let value=|name:&str|get(name)?.get("stringValue")?.as_str();
                if span["name"]!="rocketmq.send.stage" || value("rocketmq.sre.tenant")!=Some(&tenant) ||value("rocketmq.cluster")!=Some(context.external_cluster)||value("rocketmq.send.topic")!=Some(topic){return Err(malformed());}
                let id=span["spanID"].as_str().filter(|s|valid_id(s,16)).ok_or_else(malformed)?;
                let parent=value("span:parentID").filter(|s|valid_id(s,16));
                let stage=value("rocketmq.send.stage").filter(|v| matches!(*v,"producer_sync"|"proxy_forward")).ok_or_else(malformed)?;
                let outcome=value("rocketmq.send.outcome").filter(|v|matches!(*v,"completed"|"error"|"timeout")).ok_or_else(malformed)?;
                let ppm=get("rocketmq.send.root_sampling_ppm").and_then(|v|v["intValue"].as_str()).and_then(|s|s.parse::<u32>().ok()).filter(|n|*n<=1_000_000).ok_or_else(malformed)?;
                let integer=|key:&str|span[key].as_str()?.parse::<i64>().ok();
                let start=integer("startTimeUnixNano").ok_or_else(malformed)?;
                // The protobuf JSON encoding elides the default zero duration.
                let duration=if span.get("durationNanos").is_none(){0}else{integer("durationNanos").ok_or_else(malformed)?};
                let end=start.checked_add(duration).filter(|end|*end>=start).ok_or_else(malformed)?;
                if Some(start)<context.time_range_start.timestamp_nanos_opt()||Some(end)>context.time_range_end.timestamp_nanos_opt(){clipped=true;continue;}
                if scoped.insert(id,(parent,stage,outcome,ppm,start,end)).is_some(){return Err(malformed());}
            }
            let ordinals:BTreeMap<_,_>=scoped.keys().enumerate().map(|(n,id)|(*id,n+1)).collect();
            for (id,(parent,stage,outcome,ppm,start,end)) in scoped {
                if rows.len()==span_limit{clipped=true;break;}
                rows.push(json!({"trace":trace_index+1,"span":ordinals[id],"parent":parent.and_then(|p|ordinals.get(p)),"stage":stage,"outcome":outcome,"root_sampling_ppm":ppm,"start_ns":start.to_string(),"end_ns":end.to_string()}));
            }
        }
        let now=chrono::Utc::now();
        let content=json!({"observation_schema":"rocketmq.send-stage-samples.v1","unit":"ns","coverage":"sampled","tenant_id":context.tenant_id,"cluster_id":context.cluster_id,"topic":topic,"window_start":context.time_range_start,"window_end":context.time_range_end,"search_clipped":clipped,"samples":rows});
        let mut out=SourceOutput::available(content,now).with_exposure(EvidenceExposure::TempoApi);
        out.partial=true;
        out.coverage=CoverageStatus::Partial;
        out.sensitivity=Sensitivity::Confidential;
        Ok(out)
    }
}

fn malformed()->ConnectorError {ConnectorError::source("Tempo stage search returned inconsistent scoped samples")}
fn valid_id(s:&str,bytes:usize)->bool {s.len()==bytes && s.bytes().all(|c|c.is_ascii_hexdigit()) && s.bytes().any(|c|c!=b'0')}
