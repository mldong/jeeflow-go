package engine

import (
	"reflect"
	"strings"

	"github.com/mldong/jeeflow-go/model"
	"github.com/mldong/jeeflow-go/spi"
)

// ─── Candidate Handler（issues/260）───────────────────────────────────────────
//
// 注册名逐字沿用 Java FQCN，跨语言流程 JSON 可直接复用。
// CandidateHandler 是旧形状；新增 CandidateContextHandler 提供执行上下文。
// RegisterCandidate/RegisterGlobalCandidate 两者都接受，并通过适配器兼容旧实现。

const (
	// HandlerGlobalCandidate 指定用户和角色候选人。
	HandlerGlobalCandidate = "com.mldong.jeeflow.interceptor.impl.GlobalCandidateHandler"
	// HandlerPostCandidate 指定岗位候选人。
	HandlerPostCandidate = "com.mldong.jeeflow.interceptor.impl.PostCandidateHandler"
	// HandlerDeptLeaderCandidate 指定部门负责人候选人。
	HandlerDeptLeaderCandidate = "com.mldong.jeeflow.interceptor.impl.DeptLeaderCandidateHandler"
	// HandlerDeptMainLeaderCandidate 指定部门分管领导候选人。
	HandlerDeptMainLeaderCandidate = "com.mldong.jeeflow.interceptor.impl.DeptMainLeaderCandidateHandler"
	// HandlerSameAsAssigneeCandidate 与下一节点办理人一致候选人。
	HandlerSameAsAssigneeCandidate = "com.mldong.jeeflow.interceptor.impl.SameAsAssigneeCandidateHandler"
	// HandlerFormFieldCandidate 表单字段候选人。
	HandlerFormFieldCandidate = "com.mldong.jeeflow.interceptor.impl.FormFieldCandidateHandler"
)

// CandidateExecutionContext 候选人处理类的轻量执行上下文。
// candidatePage 只构造上下文，不创建任务、不写仓储、不触发事件。
type CandidateExecutionContext struct {
	Node             *model.FlowNode
	ProcessInstance  *model.ProcessInstance
	ProcessTask      *model.ProcessTask
	Operator         string
	Args             map[string]interface{}
	ProcessModel     *model.FlowModel
	Registry         *HandlerRegistry
	LegacyAssignment AssignmentHandler
}

// CandidateHandler 旧候选人处理接口（兼容既有自定义实现）。
type CandidateHandler interface {
	Handle(node *model.FlowNode) []string
}

// CandidateContextHandler 带执行上下文的候选人处理接口。
// Go 不支持方法重载，使用 HandleWithContext 作为 Java handle(task, execution) 的等价物。
type CandidateContextHandler interface {
	HandleWithContext(node *model.FlowNode, execution *CandidateExecutionContext) []string
}

type candidateHandlerAdapter struct {
	legacy CandidateHandler
}

func (a candidateHandlerAdapter) HandleWithContext(node *model.FlowNode, _ *CandidateExecutionContext) []string {
	if a.legacy == nil {
		return nil
	}
	return a.legacy.Handle(node)
}

func adaptCandidateHandler(handler interface{}) CandidateContextHandler {
	switch h := handler.(type) {
	case CandidateContextHandler:
		return h
	case CandidateHandler:
		return candidateHandlerAdapter{legacy: h}
	default:
		return nil
	}
}

// CandidateContext 由引擎装配候选人上下文，保留默认参与者解析所需的注册表与旧扩展点。
func (e *EngineImpl) CandidateContext(node *model.FlowNode, task *model.ProcessTask,
	inst *model.ProcessInstance, operator string, args map[string]interface{}, flow *model.FlowModel) *CandidateExecutionContext {
	execution := &CandidateExecutionContext{
		Node: node, ProcessTask: task, ProcessInstance: inst, Operator: operator,
		Args: args, ProcessModel: flow, Registry: e.registry,
	}
	if e.ext != nil {
		execution.LegacyAssignment = e.ext.AssignmentHandler
	}
	return execution
}

// ResolveCandidates 汇总全局实例、节点指定处理类和默认静态来源，并按用户 ID 保序去重。
// fallback 用于未装配内置注册表时仍保留 candidateUsers/candidateGroups 的既有语义。
func (e *EngineImpl) ResolveCandidates(node *model.FlowNode, execution *CandidateExecutionContext, fallback CandidateHandler) []string {
	if e == nil || e.registry == nil {
		if fallback == nil {
			return nil
		}
		return spi.NormalizeActors(fallback.Handle(node)...)
	}
	return e.registry.ResolveCandidates(node, execution, fallback)
}

// ─── CandidateSupport ────────────────────────────────────────────────────────

// SplitCandidateValues 解析候选输入：字符串按英文逗号拆；数组/集合逐元素读取且不二次拆逗号。
// trim 后丢弃空值，"0" 合法；返回值按首次出现顺序去重。
func SplitCandidateValues(value interface{}) []string {
	if value == nil {
		return nil
	}
	var raw []string
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.String:
		raw = strings.Split(toString(value), ",")
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			item := rv.Index(i)
			for item.IsValid() && item.Kind() == reflect.Interface && !item.IsNil() {
				item = item.Elem()
			}
			if !item.IsValid() || isNilValue(item) {
				continue
			}
			raw = append(raw, toString(item.Interface()))
		}
	default:
		if isNilValue(rv) {
			return nil
		}
		raw = append(raw, toString(value))
	}
	return spi.NormalizeActors(raw...)
}

// FindCandidateFieldValue 按 issues/254/258 的四档顺序查找表单字段，键存在即命中（null 也命中）。
func FindCandidateFieldValue(args map[string]interface{}, nodeKey string) interface{} {
	if args == nil || nodeKey == "" {
		return nil
	}
	if v, ok := args["f_"+nodeKey]; ok {
		return v
	}
	if v, ok := args[nodeKey]; ok {
		return v
	}
	if i := strings.LastIndex(nodeKey, "#"); i >= 0 && i < len(nodeKey)-1 {
		field := nodeKey[i+1:]
		if v, ok := args[field]; ok {
			return v
		}
		if v, ok := args["f_"+field]; ok {
			return v
		}
	}
	if m := numberSuffixPattern.FindStringSubmatch(nodeKey); len(m) >= 2 {
		if v, ok := args["f_"+m[1]]; ok {
			return v
		}
		if v, ok := args[m[1]]; ok {
			return v
		}
	}
	return nil
}

// HasCandidateSource 判断目标节点是否配置候选来源，供 candidatePage 区分未配置与配置后为空。
func HasCandidateSource(node *model.FlowNode) bool {
	if node == nil {
		return false
	}
	for _, key := range []string{"candidateUsers", "candidateGroups", "candidatePosts", "candidateDeptIds"} {
		if len(SplitCandidateValues(candidateProperty(node, key))) > 0 {
			return true
		}
	}
	handler := strings.TrimSpace(toString(candidateProperty(node, "candidateHandler")))
	// candidateHandler 非空已覆盖 SameAsAssignee；Java 参考中的 assignee/assignmentHandler
	// 附加条件在 handler 非空判断之后，因此不再重复判断。
	return handler != ""
}

func candidateProperty(node *model.FlowNode, key string) interface{} {
	if node == nil {
		return nil
	}
	if v, ok := node.Properties[key]; ok && v != nil {
		if text, isString := v.(string); !isString || strings.TrimSpace(text) != "" {
			return v
		}
	}
	if field, ok := node.Properties["field"].(map[string]interface{}); ok {
		return field[key]
	}
	if v, ok := node.Properties[key]; ok {
		return v
	}
	return nil
}

func candidateHandlerName(node *model.FlowNode) string {
	return strings.TrimSpace(toString(candidateProperty(node, "candidateHandler")))
}

// ─── 六枚内置候选人处理类 ────────────────────────────────────────────────────

// GlobalCandidateHandler 合并 candidateUsers 与 candidateGroups（角色）结果。
type GlobalCandidateHandler struct {
	orgProv spi.OrgUserProvider
}

// NewGlobalCandidateHandler 构造默认静态候选处理器。
func NewGlobalCandidateHandler(orgProv spi.OrgUserProvider) *GlobalCandidateHandler {
	return &GlobalCandidateHandler{orgProv: orgProv}
}

func (h *GlobalCandidateHandler) Handle(node *model.FlowNode) []string {
	if node == nil {
		return nil
	}
	result := SplitCandidateValues(candidateProperty(node, "candidateUsers"))
	if h != nil && h.orgProv != nil {
		for _, roleCode := range SplitCandidateValues(candidateProperty(node, "candidateGroups")) {
			ids, err := h.orgProv.FindByRole(roleCode)
			if err != nil {
				continue
			}
			result = append(result, ids...)
		}
	}
	return spi.NormalizeActors(result...)
}

func (h *GlobalCandidateHandler) HandleWithContext(node *model.FlowNode, _ *CandidateExecutionContext) []string {
	return h.Handle(node)
}

// PostCandidateHandler 按 candidatePosts 逐个岗位查询用户。
type PostCandidateHandler struct {
	postProv spi.PostUserProvider
}

func (h *PostCandidateHandler) Handle(node *model.FlowNode) []string {
	if node == nil || h == nil || h.postProv == nil {
		return nil
	}
	var result []string
	for _, postCode := range SplitCandidateValues(candidateProperty(node, "candidatePosts")) {
		ids, err := h.postProv.FindByPost(postCode)
		if err != nil {
			continue
		}
		result = append(result, ids...)
	}
	return spi.NormalizeActors(result...)
}

func (h *PostCandidateHandler) HandleWithContext(node *model.FlowNode, _ *CandidateExecutionContext) []string {
	return h.Handle(node)
}

// DeptLeaderCandidateHandler 按 candidateDeptIds 查询部门负责人。
type DeptLeaderCandidateHandler struct {
	orgProv spi.OrgUserProvider
}

func (h *DeptLeaderCandidateHandler) Handle(node *model.FlowNode) []string {
	if h == nil {
		return nil
	}
	return resolveDeptCandidates(node, h.orgProv, false)
}

func (h *DeptLeaderCandidateHandler) HandleWithContext(node *model.FlowNode, _ *CandidateExecutionContext) []string {
	return h.Handle(node)
}

// DeptMainLeaderCandidateHandler 按 candidateDeptIds 查询部门分管领导。
type DeptMainLeaderCandidateHandler struct {
	orgProv spi.OrgUserProvider
}

func (h *DeptMainLeaderCandidateHandler) Handle(node *model.FlowNode) []string {
	if h == nil {
		return nil
	}
	return resolveDeptCandidates(node, h.orgProv, true)
}

func (h *DeptMainLeaderCandidateHandler) HandleWithContext(node *model.FlowNode, _ *CandidateExecutionContext) []string {
	return h.Handle(node)
}

func resolveDeptCandidates(node *model.FlowNode, provider spi.OrgUserProvider, mainLeader bool) []string {
	if node == nil || provider == nil {
		return nil
	}
	var result []string
	for _, deptID := range SplitCandidateValues(candidateProperty(node, "candidateDeptIds")) {
		var ids []string
		var err error
		if mainLeader {
			ids, err = provider.FindDeptMainLeaders(deptID)
		} else {
			ids, err = provider.FindDeptLeaders(deptID)
		}
		if err != nil {
			continue
		}
		result = append(result, ids...)
	}
	return spi.NormalizeActors(result...)
}

// SameAsAssigneeCandidateHandler 复用目标节点默认参与者解析，不读取 tf_nextNodeOperator。
type SameAsAssigneeCandidateHandler struct{}

func (h *SameAsAssigneeCandidateHandler) Handle(_ *model.FlowNode) []string {
	return nil
}

func (h *SameAsAssigneeCandidateHandler) HandleWithContext(node *model.FlowNode, execution *CandidateExecutionContext) []string {
	if node == nil || execution == nil || execution.ProcessInstance == nil {
		return nil
	}
	actors := resolveDefaultActors(node, execution.ProcessInstance, execution.Operator,
		execution.Args, execution.Registry, execution.LegacyAssignment)
	return spi.NormalizeActors(actors...)
}

// FormFieldCandidateHandler 按目标节点编码从执行上下文变量中读取候选人。
type FormFieldCandidateHandler struct{}

func (h *FormFieldCandidateHandler) Handle(_ *model.FlowNode) []string {
	return nil
}

func (h *FormFieldCandidateHandler) HandleWithContext(node *model.FlowNode, execution *CandidateExecutionContext) []string {
	if node == nil || execution == nil {
		return nil
	}
	return SplitCandidateValues(FindCandidateFieldValue(execution.Args, node.ID))
}

// RegisterBuiltinCandidates 注册六枚内置候选人处理类。
// orgProv/postProv 可空：处理类仍注册，缺失 Provider 时返回空候选。
func RegisterBuiltinCandidates(reg *HandlerRegistry, orgProv spi.OrgUserProvider, postProv ...spi.PostUserProvider) {
	if reg == nil {
		return
	}
	var post spi.PostUserProvider
	if len(postProv) > 0 {
		post = postProv[0]
	}
	reg.RegisterCandidate(HandlerGlobalCandidate, NewGlobalCandidateHandler(orgProv))
	reg.RegisterCandidate(HandlerPostCandidate, &PostCandidateHandler{postProv: post})
	reg.RegisterCandidate(HandlerDeptLeaderCandidate, &DeptLeaderCandidateHandler{orgProv: orgProv})
	reg.RegisterCandidate(HandlerDeptMainLeaderCandidate, &DeptMainLeaderCandidateHandler{orgProv: orgProv})
	reg.RegisterCandidate(HandlerSameAsAssigneeCandidate, &SameAsAssigneeCandidateHandler{})
	reg.RegisterCandidate(HandlerFormFieldCandidate, &FormFieldCandidateHandler{})
}

var (
	_ CandidateHandler        = (*GlobalCandidateHandler)(nil)
	_ CandidateContextHandler = (*GlobalCandidateHandler)(nil)
	_ CandidateHandler        = (*PostCandidateHandler)(nil)
	_ CandidateContextHandler = (*PostCandidateHandler)(nil)
	_ CandidateHandler        = (*DeptLeaderCandidateHandler)(nil)
	_ CandidateContextHandler = (*DeptLeaderCandidateHandler)(nil)
	_ CandidateHandler        = (*DeptMainLeaderCandidateHandler)(nil)
	_ CandidateContextHandler = (*DeptMainLeaderCandidateHandler)(nil)
	_ CandidateHandler        = (*SameAsAssigneeCandidateHandler)(nil)
	_ CandidateContextHandler = (*SameAsAssigneeCandidateHandler)(nil)
	_ CandidateHandler        = (*FormFieldCandidateHandler)(nil)
	_ CandidateContextHandler = (*FormFieldCandidateHandler)(nil)
)
