package task

// GetTasks 读取字段；nil 接收者返回字段零值。
func (v *State) GetTasks() map[uint64]*Instance {
	if v == nil {
		var zero map[uint64]*Instance
		return zero
	}
	return v.Tasks
}

// SetTasks 直接设置字段，不执行任务校验、脏标记或回调。
func (v *State) SetTasks(value map[uint64]*Instance) { v.Tasks = value }

// GetCycleStart 读取字段；nil 接收者返回字段零值。
func (v *State) GetCycleStart() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.CycleStart
}

// SetCycleStart 直接设置字段，不执行任务校验、脏标记或回调。
func (v *State) SetCycleStart(value int64) { v.CycleStart = value }
