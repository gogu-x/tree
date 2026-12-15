package task

// GetKind 读取字段；nil 接收者返回字段零值。
func (v *Change) GetKind() Kind {
	if v == nil {
		var zero Kind
		return zero
	}
	return v.Kind
}

// SetKind 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Change) SetKind(value Kind) { v.Kind = value }

// GetBefore 读取字段；nil 接收者返回字段零值。
func (v *Change) GetBefore() Instance {
	if v == nil {
		var zero Instance
		return zero
	}
	return v.Before
}

// SetBefore 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Change) SetBefore(value Instance) { v.Before = value }

// GetAfter 读取字段；nil 接收者返回字段零值。
func (v *Change) GetAfter() Instance {
	if v == nil {
		var zero Instance
		return zero
	}
	return v.After
}

// SetAfter 直接设置字段，不执行任务校验、脏标记或回调。
func (v *Change) SetAfter(value Instance) { v.After = value }
