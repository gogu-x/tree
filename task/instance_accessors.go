package task

// GetID 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetID() uint64 {
	if v == nil {
		var zero uint64
		return zero
	}
	return v.ID
}

// SetID 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetID(value uint64) { v.ID = value }

// GetConfigID 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetConfigID() uint32 {
	if v == nil {
		var zero uint32
		return zero
	}
	return v.ConfigID
}

// SetConfigID 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetConfigID(value uint32) { v.ConfigID = value }

// GetGoal 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetGoal() uint32 {
	if v == nil {
		var zero uint32
		return zero
	}
	return v.Goal
}

// SetGoal 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetGoal(value uint32) { v.Goal = value }

// GetTarget 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetTarget() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.Target
}

// SetTarget 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetTarget(value int64) { v.Target = value }

// GetParams 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetParams() []int64 {
	if v == nil {
		var zero []int64
		return zero
	}
	return v.Params
}

// SetParams 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetParams(value []int64) { v.Params = value }

// GetProgress 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetProgress() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.Progress
}

// SetProgress 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetProgress(value int64) { v.Progress = value }

// GetStatus 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetStatus() Status {
	if v == nil {
		var zero Status
		return zero
	}
	return v.Status
}

// SetStatus 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetStatus(value Status) { v.Status = value }

// GetExpireAt 读取字段；nil 接收者返回字段零值。
func (v *Instance) GetExpireAt() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.ExpireAt
}

// SetExpireAt 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Instance) SetExpireAt(value int64) { v.ExpireAt = value }
