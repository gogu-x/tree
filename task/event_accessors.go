package task

// GetGoal 读取字段；nil 接收者返回字段零值。
func (v *Event) GetGoal() uint32 {
	if v == nil {
		var zero uint32
		return zero
	}
	return v.Goal
}

// SetGoal 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Event) SetGoal(value uint32) { v.Goal = value }

// GetCount 读取字段；nil 接收者返回字段零值。
func (v *Event) GetCount() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.Count
}

// SetCount 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Event) SetCount(value int64) { v.Count = value }

// GetParam 读取字段；nil 接收者返回字段零值。
func (v *Event) GetParam() int64 {
	if v == nil {
		var zero int64
		return zero
	}
	return v.Param
}

// SetParam 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Event) SetParam(value int64) { v.Param = value }

// GetData 读取字段；nil 接收者返回字段零值。
func (v *Event) GetData() any {
	if v == nil {
		var zero any
		return zero
	}
	return v.Data
}

// SetData 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Event) SetData(value any) { v.Data = value }
