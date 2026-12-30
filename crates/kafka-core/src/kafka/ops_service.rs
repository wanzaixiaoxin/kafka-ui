use std::collections::BTreeMap;
use std::ffi::CStr;
use std::os::raw::{c_char, c_int};
use std::ptr;
use std::time::{Duration, Instant};

use rdkafka::admin::AdminClient;
use rdkafka::bindings as rdsys;
use rdkafka::client::DefaultClientContext;
use serde::{Deserialize, Serialize};

const ADMIN_TIMEOUT_MS: c_int = 15000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerNodeDetail {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub partition_count: usize,
    pub leader_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterAdminInfo {
    pub cluster_id: String,
    pub controller_id: Option<i32>,
    pub controller_endpoint: String,
    pub authorized_operations: Vec<String>,
    pub brokers: Vec<BrokerNodeDetail>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AclEntryInfo {
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    pub principal: String,
    pub host: String,
    pub operation: String,
    pub permission: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessVerdict {
    pub decision: String,
    pub allow_count: usize,
    pub deny_count: usize,
    pub matched: Vec<AclEntryInfo>,
}

#[derive(Debug, Clone)]
pub struct GroupMemberAdminInfo {
    pub client_id: String,
    pub member_id: String,
    pub host: String,
    pub group_instance_id: Option<String>,
    pub assignments: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct GroupAdminMeta {
    pub state: String,
    pub assignor: String,
    pub group_type: String,
    pub coordinator: String,
    pub members: Vec<GroupMemberAdminInfo>,
}

struct QueueGuard(*mut rdsys::rd_kafka_queue_t);
impl Drop for QueueGuard {
    fn drop(&mut self) {
        unsafe {
            if !self.0.is_null() {
                rdsys::rd_kafka_queue_destroy(self.0);
            }
        }
    }
}

struct AdminOptionsGuard(*mut rdsys::rd_kafka_AdminOptions_t);
impl Drop for AdminOptionsGuard {
    fn drop(&mut self) {
        unsafe {
            if !self.0.is_null() {
                rdsys::rd_kafka_AdminOptions_destroy(self.0);
            }
        }
    }
}

struct EventGuard(*mut rdsys::rd_kafka_event_t);
impl Drop for EventGuard {
    fn drop(&mut self) {
        unsafe {
            if !self.0.is_null() {
                rdsys::rd_kafka_event_destroy(self.0);
            }
        }
    }
}

struct BindingGuard(*mut rdsys::rd_kafka_AclBinding_t);
impl Drop for BindingGuard {
    fn drop(&mut self) {
        unsafe {
            if !self.0.is_null() {
                rdsys::rd_kafka_AclBinding_destroy(self.0);
            }
        }
    }
}

fn make_admin_options(
    rk: *mut rdsys::rd_kafka_t,
    op: rdsys::rd_kafka_admin_op_t,
) -> Result<AdminOptionsGuard, String> {
    unsafe {
        let opts = rdsys::rd_kafka_AdminOptions_new(rk, op);
        if opts.is_null() {
            return Err("创建 AdminOptions 失败".to_string());
        }
        let guard = AdminOptionsGuard(opts);
        let mut errbuf = vec![0u8; 256];
        let code = rdsys::rd_kafka_AdminOptions_set_request_timeout(
            guard.0,
            ADMIN_TIMEOUT_MS,
            errbuf.as_mut_ptr() as *mut c_char,
            errbuf.len(),
        );
        if (code as i32) != 0 {
            let msg = CStr::from_ptr(errbuf.as_ptr() as *const c_char)
                .to_string_lossy()
                .to_string();
            return Err(format!("设置超时参数失败: {msg}"));
        }
        Ok(guard)
    }
}

fn poll_for_event(
    rkqu: *mut rdsys::rd_kafka_queue_t,
    expected_type: c_int,
) -> Result<EventGuard, String> {
    let deadline = Instant::now() + Duration::from_millis(ADMIN_TIMEOUT_MS as u64 + 3000);
    while Instant::now() < deadline {
        let remaining_ms = deadline.saturating_duration_since(Instant::now()).as_millis().min(1000) as c_int;
        let ev = unsafe { rdsys::rd_kafka_queue_poll(rkqu, remaining_ms.max(1)) };
        if ev.is_null() {
            continue;
        }
        let guard = EventGuard(ev);
        let et = unsafe { rdsys::rd_kafka_event_type(ev) };
        if et == rdsys::RD_KAFKA_EVENT_ERROR || et == expected_type {
            let err = unsafe { rdsys::rd_kafka_event_error(ev) };
            if (err as i32) != 0 {
                let msg = unsafe { cstr_lossy(rdsys::rd_kafka_event_error_string(ev)) };
                return Err(msg.unwrap_or_else(|| format!("Kafka Admin 返回错误码 {}", err as i32)));
            }
            if et == expected_type {
                return Ok(guard);
            }
            return Err("收到非预期的 Admin 响应事件".to_string());
        }
    }
    Err("Kafka Admin 请求超时".to_string())
}

unsafe fn cstr_lossy(p: *const c_char) -> Option<String> {
    if p.is_null() {
        return None;
    }
    Some(CStr::from_ptr(p).to_string_lossy().to_string())
}

fn restype_display(rt: rdsys::rd_kafka_ResourceType_t) -> &'static str {
    match rt {
        rdsys::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC => "Topic",
        rdsys::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_GROUP => "Group",
        rdsys::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_BROKER => "Cluster",
        rdsys::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TRANSACTIONAL_ID => "TransactionalId",
        _ => "Other",
    }
}

pub fn cluster_admin_info(
    admin: &AdminClient<DefaultClientContext>,
) -> Result<ClusterAdminInfo, String> {
    let metadata = admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .map_err(|e| format!("获取集群元数据失败: {e}"))?;

    let mut leader_counts: BTreeMap<i32, usize> = BTreeMap::new();
    let mut part_counts: BTreeMap<i32, usize> = BTreeMap::new();
    for t in metadata.topics() {
        for p in t.partitions() {
            for r in p.replicas() {
                *part_counts.entry(*r).or_insert(0) += 1;
            }
            if p.leader() >= 0 {
                *leader_counts.entry(p.leader()).or_insert(0) += 1;
            }
        }
    }

    let mut rack_map: BTreeMap<i32, Option<String>> = BTreeMap::new();
    let mut controller_id = None;
    let mut controller_endpoint = String::new();
    let mut cluster_id = admin.inner().fetch_cluster_id(Duration::from_secs(5)).unwrap_or_default();
    let mut authorized_operations: Vec<String> = Vec::new();

    unsafe {
        let rk = admin.inner().native_ptr();
        let rkqu = QueueGuard(rdsys::rd_kafka_queue_new(rk));
        if rkqu.0.is_null() {
            return Err("创建 Admin 事件队列失败".to_string());
        }
        let opts = make_admin_options(rk, rdsys::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECLUSTER)?;
        rdsys::rd_kafka_DescribeCluster(rk, opts.0, rkqu.0);
        let ev = poll_for_event(rkqu.0, rdsys::RD_KAFKA_EVENT_DESCRIBECLUSTER_RESULT)?;
        let res = rdsys::rd_kafka_event_DescribeCluster_result(ev.0);
        if !res.is_null() {
            let cid = rdsys::rd_kafka_DescribeCluster_result_cluster_id(res);
            if let Some(s) = cstr_lossy(cid) {
                if !s.is_empty() {
                    cluster_id = s;
                }
            }
            let ctrl = rdsys::rd_kafka_DescribeCluster_result_controller(res);
            if !ctrl.is_null() {
                let id = rdsys::rd_kafka_Node_id(ctrl);
                controller_id = Some(id);
                let host = cstr_lossy(rdsys::rd_kafka_Node_host(ctrl)).unwrap_or_default();
                let port = rdsys::rd_kafka_Node_port(ctrl);
                controller_endpoint = format!("{host}:{port}");
            }
            let mut n_cnt: usize = 0;
            let nodes = rdsys::rd_kafka_DescribeCluster_result_nodes(res, &mut n_cnt);
            if !nodes.is_null() && n_cnt > 0 {
                let arr = std::slice::from_raw_parts(nodes, n_cnt);
                for &node in arr {
                    if node.is_null() {
                        continue;
                    }
                    let nid = rdsys::rd_kafka_Node_id(node);
                    let rack = cstr_lossy(rdsys::rd_kafka_Node_rack(node)).filter(|s| !s.is_empty());
                    rack_map.insert(nid, rack);
                }
            }
            let mut op_cnt: usize = 0;
            let ops = rdsys::rd_kafka_DescribeCluster_result_authorized_operations(res, &mut op_cnt);
            if !ops.is_null() && op_cnt > 0 {
                let arr = std::slice::from_raw_parts(ops, op_cnt);
                for &op in arr {
                    if let Some(name) = cstr_lossy(rdsys::rd_kafka_AclOperation_name(op)) {
                        authorized_operations.push(name);
                    }
                }
            }
        }
    }

    authorized_operations.sort();
    authorized_operations.dedup();

    let brokers = metadata
        .brokers()
        .iter()
        .map(|b| BrokerNodeDetail {
            id: b.id(),
            host: b.host().to_string(),
            port: b.port(),
            rack: rack_map.get(&b.id()).cloned().flatten(),
            partition_count: part_counts.get(&b.id()).copied().unwrap_or(0),
            leader_count: leader_counts.get(&b.id()).copied().unwrap_or(0),
        })
        .collect();

    Ok(ClusterAdminInfo {
        cluster_id,
        controller_id,
        controller_endpoint,
        authorized_operations,
        brokers,
    })
}

pub fn describe_acls(
    admin: &AdminClient<DefaultClientContext>,
    resource_type: &str,
) -> Result<Vec<AclEntryInfo>, String> {
    use rdsys::rd_kafka_ResourceType_t as RT;
    let rt_filter = match resource_type {
        "topic" => RT::RD_KAFKA_RESOURCE_TOPIC,
        "group" => RT::RD_KAFKA_RESOURCE_GROUP,
        "cluster" => RT::RD_KAFKA_RESOURCE_BROKER,
        "transactional_id" => RT::RD_KAFKA_RESOURCE_TRANSACTIONAL_ID,
        _ => RT::RD_KAFKA_RESOURCE_ANY,
    };

    let mut out = Vec::new();
    unsafe {
        let rk = admin.inner().native_ptr();
        let rkqu = QueueGuard(rdsys::rd_kafka_queue_new(rk));
        if rkqu.0.is_null() {
            return Err("创建 Admin 事件队列失败".to_string());
        }
        let mut errbuf = vec![0u8; 256];
        let filter = BindingGuard(rdsys::rd_kafka_AclBindingFilter_new(
            rt_filter,
            ptr::null(),
            rdsys::rd_kafka_ResourcePatternType_t::RD_KAFKA_RESOURCE_PATTERN_ANY,
            ptr::null(),
            ptr::null(),
            rdsys::rd_kafka_AclOperation_t::RD_KAFKA_ACL_OPERATION_ANY,
            rdsys::rd_kafka_AclPermissionType_t::RD_KAFKA_ACL_PERMISSION_TYPE_ANY,
            errbuf.as_mut_ptr() as *mut c_char,
            errbuf.len(),
        ));
        if filter.0.is_null() {
            let msg = cstr_lossy(errbuf.as_ptr() as *const c_char)
                .unwrap_or_else(|| "创建 ACL 过滤器失败".to_string());
            return Err(msg);
        }

        let opts = make_admin_options(rk, rdsys::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBEACLS)?;
        rdsys::rd_kafka_DescribeAcls(rk, filter.0, opts.0, rkqu.0);
        let ev = poll_for_event(rkqu.0, rdsys::RD_KAFKA_EVENT_DESCRIBEACLS_RESULT)?;
        let res = rdsys::rd_kafka_event_DescribeAcls_result(ev.0);
        if res.is_null() {
            return Err("解析 ACL 查询结果失败".to_string());
        }
        let mut cnt: usize = 0;
        let acls = rdsys::rd_kafka_DescribeAcls_result_acls(res, &mut cnt);
        if !acls.is_null() && cnt > 0 {
            let arr = std::slice::from_raw_parts(acls, cnt);
            for &acl in arr {
                if acl.is_null() {
                    continue;
                }
                let pattern = cstr_lossy(rdsys::rd_kafka_ResourcePatternType_name(rdsys::rd_kafka_AclBinding_resource_pattern_type(acl)))
                    .unwrap_or_else(|| "LITERAL".into());
                let op = cstr_lossy(rdsys::rd_kafka_AclOperation_name(rdsys::rd_kafka_AclBinding_operation(acl)))
                    .unwrap_or_default()
                    .to_ascii_uppercase();
                let perm = cstr_lossy(rdsys::rd_kafka_AclPermissionType_name(rdsys::rd_kafka_AclBinding_permission_type(acl)))
                    .unwrap_or_default()
                    .to_ascii_uppercase();
                out.push(AclEntryInfo {
                    resource_type: restype_display(rdsys::rd_kafka_AclBinding_restype(acl)).to_string(),
                    resource_name: cstr_lossy(rdsys::rd_kafka_AclBinding_name(acl)).unwrap_or_default(),
                    pattern_type: pattern.to_ascii_uppercase(),
                    principal: cstr_lossy(rdsys::rd_kafka_AclBinding_principal(acl)).unwrap_or_default(),
                    host: cstr_lossy(rdsys::rd_kafka_AclBinding_host(acl)).unwrap_or_default(),
                    operation: op,
                    permission: perm,
                });
            }
        }
    }

    out.sort_by(|a, b| {
        a.resource_type
            .cmp(&b.resource_type)
            .then_with(|| a.resource_name.cmp(&b.resource_name))
            .then_with(|| a.principal.cmp(&b.principal))
    });
    Ok(out)
}

fn principal_matches(acl_principal: &str, query_principal: &str) -> bool {
    if acl_principal == query_principal || acl_principal == "*" {
        return true;
    }
    if let Some(prefix) = acl_principal.strip_suffix('*') {
        return query_principal.starts_with(prefix);
    }
    false
}

fn pattern_matches(pattern_type: &str, acl_name: &str, resource_name: &str) -> bool {
    match pattern_type {
        "PREFIXED" => resource_name.starts_with(acl_name),
        "ANY" | "MATCH" => true,
        _ => acl_name == resource_name,
    }
}

pub fn evaluate_access(
    acls: &[AclEntryInfo],
    resource_type: &str,
    resource_name: &str,
    principal: &str,
    operation: &str,
) -> AccessVerdict {
    let norm_principal = if principal.trim().contains(':') {
        principal.trim().to_string()
    } else {
        format!("User:{}", principal.trim())
    };
    let op_upper = operation.trim().to_ascii_uppercase();

    let matched: Vec<AclEntryInfo> = acls
        .iter()
        .filter(|a| {
            a.resource_type.eq_ignore_ascii_case(resource_type)
                && (a.operation == op_upper || a.operation == "ALL")
                && principal_matches(&a.principal, &norm_principal)
                && pattern_matches(&a.pattern_type, &a.resource_name, resource_name)
        })
        .cloned()
        .collect();

    let deny_count = matched.iter().filter(|a| a.permission == "DENY").count();
    let allow_count = matched.iter().filter(|a| a.permission == "ALLOW").count();
    let decision = if deny_count > 0 {
        "deny"
    } else if allow_count > 0 {
        "allow"
    } else {
        "none"
    }
    .to_string();

    AccessVerdict {
        decision,
        allow_count,
        deny_count,
        matched,
    }
}

pub fn describe_group_admin(
    admin: &AdminClient<DefaultClientContext>,
    group_id: &str,
) -> Result<GroupAdminMeta, String> {
    unsafe {
        let rk = admin.inner().native_ptr();
        let rkqu = QueueGuard(rdsys::rd_kafka_queue_new(rk));
        if rkqu.0.is_null() {
            return Err("创建 Admin 事件队列失败".to_string());
        }
        let gid_c = std::ffi::CString::new(group_id).map_err(|e| format!("Group ID 非法: {e}"))?;
        let mut group_ptrs = [gid_c.as_ptr()];
        let opts = make_admin_options(rk, rdsys::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS)?;
        rdsys::rd_kafka_DescribeConsumerGroups(rk, group_ptrs.as_mut_ptr(), 1, opts.0, rkqu.0);
        let ev = poll_for_event(rkqu.0, rdsys::RD_KAFKA_EVENT_DESCRIBECONSUMERGROUPS_RESULT)?;
        let res = rdsys::rd_kafka_event_DescribeConsumerGroups_result(ev.0);
        if res.is_null() {
            return Err("解析消费者组详情失败".to_string());
        }
        let mut cnt: usize = 0;
        let groups = rdsys::rd_kafka_DescribeConsumerGroups_result_groups(res, &mut cnt);
        if groups.is_null() || cnt == 0 {
            return Err("消费者组不存在".to_string());
        }
        let g = *groups;
        if g.is_null() {
            return Err("消费者组描述为空".to_string());
        }
        let gerr = rdsys::rd_kafka_ConsumerGroupDescription_error(g);
        if !gerr.is_null() {
            let msg = cstr_lossy(rdsys::rd_kafka_error_string(gerr)).unwrap_or_else(|| "查询消费者组失败".into());
            return Err(msg);
        }

        let state = cstr_lossy(rdsys::rd_kafka_consumer_group_state_name(
            rdsys::rd_kafka_ConsumerGroupDescription_state(g),
        ))
        .unwrap_or_else(|| "Unknown".into());
        let group_type = cstr_lossy(rdsys::rd_kafka_consumer_group_type_name(
            rdsys::rd_kafka_ConsumerGroupDescription_type(g),
        ))
        .map(|s| {
            let mut c = s.chars();
            match c.next() {
                Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
                None => s,
            }
        })
        .unwrap_or_else(|| "Classic".into());
        let assignor = cstr_lossy(rdsys::rd_kafka_ConsumerGroupDescription_partition_assignor(g)).unwrap_or_default();

        let mut coordinator = String::new();
        let coord = rdsys::rd_kafka_ConsumerGroupDescription_coordinator(g);
        if !coord.is_null() {
            let cid = rdsys::rd_kafka_Node_id(coord);
            let host = cstr_lossy(rdsys::rd_kafka_Node_host(coord)).unwrap_or_default();
            let port = rdsys::rd_kafka_Node_port(coord);
            coordinator = format!("{cid} ({host}:{port})");
        }

        let m_count = rdsys::rd_kafka_ConsumerGroupDescription_member_count(g);
        let mut members = Vec::with_capacity(m_count);
        for idx in 0..m_count {
            let m = rdsys::rd_kafka_ConsumerGroupDescription_member(g, idx);
            if m.is_null() {
                continue;
            }
            let mut assignments = Vec::new();
            let ma = rdsys::rd_kafka_MemberDescription_assignment(m);
            if !ma.is_null() {
                let tpl = rdsys::rd_kafka_MemberAssignment_partitions(ma);
                if !tpl.is_null() {
                    let n = (*tpl).cnt.max(0) as usize;
                    if n > 0 && !(*tpl).elems.is_null() {
                        let elems = std::slice::from_raw_parts((*tpl).elems, n);
                        for el in elems {
                            let topic = cstr_lossy(el.topic as *const c_char).unwrap_or_default();
                            assignments.push(format!("{}:{}", topic, el.partition));
                        }
                    }
                }
            }
            assignments.sort();
            members.push(GroupMemberAdminInfo {
                client_id: cstr_lossy(rdsys::rd_kafka_MemberDescription_client_id(m)).unwrap_or_default(),
                member_id: cstr_lossy(rdsys::rd_kafka_MemberDescription_consumer_id(m)).unwrap_or_default(),
                host: cstr_lossy(rdsys::rd_kafka_MemberDescription_host(m)).unwrap_or_default(),
                group_instance_id: cstr_lossy(rdsys::rd_kafka_MemberDescription_group_instance_id(m)).filter(|s| !s.is_empty()),
                assignments,
            });
        }

        Ok(GroupAdminMeta {
            state,
            assignor,
            group_type,
            coordinator,
            members,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{evaluate_access, AclEntryInfo};

    fn acl(rt: &str, name: &str, pat: &str, principal: &str, op: &str, perm: &str) -> AclEntryInfo {
        AclEntryInfo {
            resource_type: rt.to_string(),
            resource_name: name.to_string(),
            pattern_type: pat.to_string(),
            principal: principal.to_string(),
            host: "*".to_string(),
            operation: op.to_string(),
            permission: perm.to_string(),
        }
    }

    #[test]
    fn literal_prefixed_and_wildcard_principal_match() {
        let acls = vec![
            acl("Topic", "orders", "PREFIXED", "User:app", "READ", "ALLOW"),
            acl("Topic", "pay", "LITERAL", "User:*", "WRITE", "ALLOW"),
        ];
        let v = evaluate_access(&acls, "Topic", "orders-2026", "app", "READ");
        assert_eq!(v.decision, "allow");
        assert_eq!(v.allow_count, 1);

        let v2 = evaluate_access(&acls, "Topic", "pay", "User:someone", "WRITE");
        assert_eq!(v2.decision, "allow");

        let v3 = evaluate_access(&acls, "Topic", "payment", "User:someone", "WRITE");
        assert_eq!(v3.decision, "none");
    }

    #[test]
    fn deny_wins_over_allow_and_all_operation_matches() {
        let acls = vec![
            acl("Topic", "orders", "LITERAL", "User:app", "ALL", "ALLOW"),
            acl("Topic", "orders", "LITERAL", "User:app", "READ", "DENY"),
            acl("Topic", "other", "LITERAL", "User:app", "READ", "ALLOW"),
        ];
        let v = evaluate_access(&acls, "Topic", "orders", "User:app", "READ");
        assert_eq!(v.decision, "deny");
        assert_eq!(v.deny_count, 1);
        assert_eq!(v.allow_count, 1);

        let v_other = evaluate_access(&acls, "Topic", "other", "User:app", "READ");
        assert_eq!(v_other.decision, "allow");
    }
}
