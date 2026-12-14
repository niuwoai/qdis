package diagnostics

const (
	overview    = "cluster_overview"
	replication = "replication_status"
	persistence = "persistence_status"
	resources   = "resource_pressure"
)

func relevant(tool, issue string) bool {
	switch issue {
	case "role_mismatch", "upstream_mismatch":
		return true
	case "not_ready":
		return tool == overview
	case "aof_error":
		return tool == overview || tool == persistence
	case "disk_full", "aof_disk_full":
		return tool == overview || tool == resources
	case "link_unknown", "link_down", "upstream_unknown", "master_unavailable", "sample_skew",
		"epoch_unknown", "epoch_mismatch", "offset_unknown", "offset_ahead":
		return tool == overview || tool == replication
	default:
		return false
	}
}

// View 空工具名供 Web 预览完整报告，未知工具不返回任何数据。
func (r Report) View(tool string) any {
	switch tool {
	case "":
		return r
	case overview, replication, persistence, resources:
	default:
		return nil
	}
	nodes := make([]map[string]any, 0, len(r.Nodes))
	for _, n := range r.Nodes {
		issues := []string{}
		for _, issue := range n.Issues {
			if relevant(tool, issue) {
				issues = append(issues, issue)
			}
		}
		row := map[string]any{"alias": n.Alias, "expected_role": n.ExpectedRole, "status": n.Status, "issues": issues}
		if s := n.Sample; s != nil {
			sample := map[string]any{"at": s.At, "role": s.Role}
			switch tool {
			case overview:
				sample["version"], sample["ready"] = s.Version, s.Ready
			case replication:
				sample["upstream"], sample["linked"] = s.Upstream, s.Linked
				sample["epoch"], sample["offset"], sample["bootstraps"] = s.Epoch, s.Offset, s.Bootstraps
				if n.LagBytes != nil {
					row["lag_bytes"] = n.LagBytes
				}
			case persistence:
				sample["aof_enabled"], sample["fsync"] = s.AOFEnabled, s.Fsync
				sample["rewrite_running"], sample["aof_error"] = s.RewriteRunning, s.AOFError
				sample["aof_bytes"], sample["dump_bytes"] = s.AOFBytes, s.DumpBytes
			case resources:
				sample["heap_bytes"], sample["peak_rss_bytes"] = s.HeapBytes, s.PeakRSSBytes
				sample["disk_free_bytes"], sample["disk_total_bytes"] = s.DiskFreeBytes, s.DiskTotalBytes
				sample["aof_disk_free_bytes"], sample["aof_disk_total_bytes"] = s.AOFFreeBytes, s.AOFTotalBytes
				sample["tenant_bytes"], sample["qps"] = s.TenantBytes, s.QPS
				sample["evicted"], sample["load1"] = s.Evicted, s.Load1
			}
			row["sample"] = sample
		}
		nodes = append(nodes, row)
	}
	return map[string]any{
		"cluster": r.Cluster, "sampled_at": r.SampledAt, "expected": r.Expected,
		"reachable": r.Reachable, "local_only": r.LocalOnly, "nodes": nodes,
	}
}
