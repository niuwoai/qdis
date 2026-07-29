package persistence

import (
	"qlite-redis/internal/redis"
)

// Stream 的快照编解码。
//
// 除条目本身，LastID / MaxDeletedID / EntriesAdded 与消费组状态都必须落盘：
// LastID 丢了会让重启后的 XADD 生成出比已删条目还小的 ID；消费组丢了则是
// 待确认消息静默消失——消费者重启后以为一切都已确认，实际那批消息再也没人处理。

func streamToData(st *redis.Stream) StreamData {
	out := StreamData{
		Entries:      make([]StreamEntryData, 0, len(st.Entries)),
		LastID:       st.LastID.String(),
		MaxDeletedID: st.MaxDeletedID.String(),
		EntriesAdded: st.EntriesAdded,
	}
	for _, e := range st.Entries {
		out.Entries = append(out.Entries, StreamEntryData{
			ID:     e.ID.String(),
			Fields: append([]string(nil), e.Fields...),
		})
	}
	for _, name := range st.SortedGroupNames() {
		g := st.Groups[name]
		gd := StreamGroupData{
			Name:             g.Name,
			LastDelivered:    g.LastDelivered.String(),
			EntriesRead:      g.EntriesRead,
			EntriesReadValid: g.EntriesReadValid,
		}
		for _, p := range g.SortedPending() {
			gd.Pending = append(gd.Pending, StreamPendingData{
				ID:            p.ID.String(),
				Consumer:      p.Consumer,
				DeliveryTime:  p.DeliveryTime,
				DeliveryCount: p.DeliveryCount,
			})
		}
		for _, cname := range g.SortedConsumerNames() {
			c := g.Consumers[cname]
			gd.Consumers = append(gd.Consumers, StreamConsumerData{
				Name:       c.Name,
				SeenTime:   c.SeenTime,
				ActiveTime: c.ActiveTime,
			})
		}
		out.Groups = append(out.Groups, gd)
	}
	return out
}

func streamFromData(sd StreamData) *redis.Stream {
	st := &redis.Stream{
		Entries:      make([]redis.StreamEntry, 0, len(sd.Entries)),
		EntriesAdded: sd.EntriesAdded,
	}
	for _, e := range sd.Entries {
		id, _ := redis.ParseStreamID(e.ID)
		st.Entries = append(st.Entries, redis.StreamEntry{
			ID:     id,
			Fields: append([]string(nil), e.Fields...),
		})
	}
	st.LastID, _ = redis.ParseStreamID(sd.LastID)
	st.MaxDeletedID, _ = redis.ParseStreamID(sd.MaxDeletedID)
	// 旧快照没有 lastId 字段，回落到最后一条记录的 ID，
	// 否则重启后 XADD 会从 0-0 重新开始并立刻撞上「ID 太小」
	if st.LastID.IsZero() && len(st.Entries) > 0 {
		st.LastID = st.Entries[len(st.Entries)-1].ID
	}

	if len(sd.Groups) > 0 {
		st.Groups = make(map[string]*redis.StreamGroup, len(sd.Groups))
		for _, gd := range sd.Groups {
			g := &redis.StreamGroup{
				Name:             gd.Name,
				EntriesRead:      gd.EntriesRead,
				EntriesReadValid: gd.EntriesReadValid,
				Pending:          make(map[redis.StreamID]*redis.StreamPending, len(gd.Pending)),
				Consumers:        make(map[string]*redis.StreamConsumer, len(gd.Consumers)),
			}
			g.LastDelivered, _ = redis.ParseStreamID(gd.LastDelivered)
			for _, cd := range gd.Consumers {
				g.Consumers[cd.Name] = &redis.StreamConsumer{
					Name:       cd.Name,
					SeenTime:   cd.SeenTime,
					ActiveTime: cd.ActiveTime,
					Pending:    make(map[redis.StreamID]struct{}),
				}
			}
			for _, pd := range gd.Pending {
				id, _ := redis.ParseStreamID(pd.ID)
				g.Pending[id] = &redis.StreamPending{
					ID:            id,
					Consumer:      pd.Consumer,
					DeliveryTime:  pd.DeliveryTime,
					DeliveryCount: pd.DeliveryCount,
				}
				// 消费者的待确认索引由 PEL 反建，避免两份数据各自存盘后对不上
				if c, ok := g.Consumers[pd.Consumer]; ok {
					c.Pending[id] = struct{}{}
				}
			}
			st.Groups[gd.Name] = g
		}
	}
	return st
}
