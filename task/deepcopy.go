package task

import "maps"

// DeepCopy 返回 Instance 的独立副本，条件参数单独复制，修改副本不影响原任务。
func (in *Instance) DeepCopy() *Instance {
	if in == nil {
		return nil
	}
	out := *in
	if in.Params != nil {
		out.Params = append(make([]int64, 0, len(in.Params)), in.Params...)
	}
	return &out
}

// DeepCopy 返回 State 的独立副本，每个任务实例都单独复制，供宿主生成存盘快照。
func (in *State) DeepCopy() *State {
	if in == nil {
		return nil
	}
	out := *in
	if in.Tasks != nil {
		out.Tasks = maps.Clone(in.Tasks)
		for id, instance := range out.Tasks {
			out.Tasks[id] = instance.DeepCopy()
		}
	}
	return &out
}
