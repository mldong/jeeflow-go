package persist_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/mldong/jeeflow-go/engine"
	"github.com/mldong/jeeflow-go/facade"
	"github.com/mldong/jeeflow-go/internal/flowsutil"
	"github.com/mldong/jeeflow-go/memory"
	"github.com/mldong/jeeflow-go/metadata"
	"github.com/mldong/jeeflow-go/model"
	"github.com/mldong/jeeflow-go/persist"
)

// 用 01-simple 流程注入 relTableName（与 Java 集成测试同构）
func registerPersistFlow(repo *memory.Repository, withRelTable bool) *model.ProcessDefine {
	data, err := os.ReadFile(filepath.Join(flowsutil.Dir(), "01-simple.json"))
	if err != nil {
		panic(err.Error())
	}
	content := string(data)
	if withRelTable {
		content = replaceFirst(content, `"type": "approval"`, `"type": "approval", "relTableName": "biz_leave"`)
	}
	def := &model.ProcessDefine{ID: 1, Name: "simple", DisplayName: "01-simple.json", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)
	return def
}

func replaceFirst(s, old, new string) string {
	i := indexOf(s, old)
	if i < 0 {
		return s
	}
	return s[:i] + new + s[i+len(old):]
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// 跑完流程：启动 → apply（applicant）→ task1（leader，同意/拒绝）
func runFlow(t *testing.T, eng *engine.EngineImpl, repo *memory.Repository, defineID int64, agree bool) *model.ProcessInstance {
	t.Helper()
	args := map[string]interface{}{
		"f_title":  "年假申请",
		"f_amount": 800.0,
		"u_deptId": "D01",
	}
	inst, err := eng.StartProcessInstanceByID(context.Background(), defineID, "user1", args)
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	doing, _ := repo.FindDoingTasks(context.Background(), inst.ID, nil)
	if len(doing) != 1 || doing[0].TaskName != "apply" {
		t.Fatalf("expected apply task, got %v", doing)
	}
	// apply（applicant 自动执行）
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "user1",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeApply)}); err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	doing, _ = repo.FindDoingTasks(context.Background(), inst.ID, nil)
	if len(doing) != 1 || doing[0].TaskName != "task1" {
		t.Fatalf("expected task1, got %v", doing)
	}
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"leader"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "leader")
	st := model.SubmitTypeAgree
	if !agree {
		st = model.SubmitTypeReject
	}
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "leader",
		map[string]interface{}{engine.KeySubmitType: int(st)}); err != nil {
		t.Fatalf("task1 failed: %v", err)
	}
	return inst
}

func countRows(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(1) FROM biz_leave").Scan(&n); err != nil {
		t.Fatalf("count failed: %v", err)
	}
	return n
}

func newWriter(t *testing.T) (*sql.DB, *persist.JdbcDynamicTableWriter) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE biz_leave (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT,
		amount REAL,
		start_time TEXT,
		process_instance_id INTEGER,
		apply_user_id TEXT,
		apply_dept_id TEXT,
		create_time TEXT,
		create_user TEXT,
		update_time TEXT,
		update_user TEXT,
		is_deleted INTEGER
	)`)
	if err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	return db, persist.NewJdbcDynamicTableWriter(db)
}

// ① 流程结束同意 → 业务表落库（f_ 去前缀 + 系统字段 + 流程上下文）
func TestFlowFinishPersist(t *testing.T) {
	repo := memory.New()
	db, w := newWriter(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerPersistFlow(repo, true)
	inst := runFlow(t, eng, repo, def.ID, true)

	var title, applyUser, applyDept, createUser string
	var pi int64
	var amount float64
	var deleted int
	err := db.QueryRow("SELECT title, amount, process_instance_id, apply_user_id, apply_dept_id, create_user, is_deleted FROM biz_leave").
		Scan(&title, &amount, &pi, &applyUser, &applyDept, &createUser, &deleted)
	if err != nil {
		t.Fatalf("query biz_leave failed: %v", err)
	}
	if title != "年假申请" || amount != 800.0 || pi != inst.ID || applyUser != "user1" ||
		applyDept != "D01" || createUser != "user1" || deleted != 0 {
		t.Fatalf("row mismatch: title=%s amount=%v pi=%d applyUser=%s applyDept=%s createUser=%s deleted=%d",
			title, amount, pi, applyUser, applyDept, createUser, deleted)
	}
	if countRows(t, db) != 1 {
		t.Fatal("expected exactly 1 row")
	}
}

// ② 不同意/退回 → 不入库
func TestRejectNoPersist(t *testing.T) {
	repo := memory.New()
	db, w := newWriter(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerPersistFlow(repo, true)
	runFlow(t, eng, repo, def.ID, false)

	if n := countRows(t, db); n != 0 {
		t.Fatalf("reject should not persist, rows=%d", n)
	}
}

// ③ 未注入 writer → 静默跳过（不落库、不报错）
func TestNoWriterSkip(t *testing.T) {
	repo := memory.New()
	db, _ := newWriter(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(nil, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerPersistFlow(repo, true)
	runFlow(t, eng, repo, def.ID, true)

	if n := countRows(t, db); n != 0 {
		t.Fatalf("no writer should skip, rows=%d", n)
	}
}

// ④ 未配置 relTableName → 缺省回落流程 name（simple）→ 表不存在 → 静默跳过
//
// 2026-11-03 owner 拍板改语义：缺表不写、不报错、不阻断流程（与 java 参考实现
// JdbcDynamicTableWriter.insert 列集为空 return null 同档）。本格旧断言"缺表必须 panic"
// 正是被拍板推翻的那一档，故改判为"不 panic + 走终态 + 零行"；边界（表在但写失败仍 panic）
// 由 ⑫ 守，issues/169 不因此放宽。
func TestNoTableNameSkip(t *testing.T) {
	repo := memory.New()
	db, w := newWriter(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerPersistFlow(repo, false)
	inst := runFlowNoPanic(t, eng, repo, def.ID)
	// 读回持久实例（引擎返回的聚合对象不承载终态迁移）
	got, err := repo.FindInstanceByID(context.Background(), inst.ID)
	if err != nil || got == nil {
		t.Fatalf("读回实例 %d: %v", inst.ID, err)
	}
	if got.State != model.InstanceStateDone {
		t.Fatalf("缺表不该阻断流程：实例应走到终态 %d，实得 %d", model.InstanceStateDone, got.State)
	}
	if n := countRows(t, db); n != 0 {
		t.Fatalf("no table name should not persist, rows=%d", n)
	}
}

// ⑤ 幂等：同实例重复触发不重复插（拦截器手动再跑一次）
func TestIdempotentFlow(t *testing.T) {
	repo := memory.New()
	db, w := newWriter(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerPersistFlow(repo, true)
	inst := runFlow(t, eng, repo, def.ID, true)

	// 模拟同链重复触发：结束节点再调一次拦截器（共享 inst.Variables）
	ic.PostHandle(context.Background(), &model.FlowNode{Type: model.TypeEnd}, inst)
	if n := countRows(t, db); n != 1 {
		t.Fatalf("idempotent failed, rows=%d", n)
	}
}

// ⑥ BIGINT 用户列（issues/19）：create_user 为 BIGINT 存 userId，operator 数字时插入不报类型错误
func TestBigintUserColumn(t *testing.T) {
	repo := memory.New()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE biz_settle (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT,
		process_instance_id INTEGER,
		apply_user_id INTEGER,
		create_user INTEGER,
		update_user INTEGER,
		is_deleted INTEGER
	)`)
	if err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	// 流程 content 注入 relTableName=biz_settle
	data, err := os.ReadFile(filepath.Join(flowsutil.Dir(), "01-simple.json"))
	if err != nil {
		t.Fatalf("read flow failed: %v", err)
	}
	content := replaceFirst(string(data), `"type": "approval"`, `"type": "approval", "relTableName": "biz_settle"`)
	def := &model.ProcessDefine{ID: 1, Name: "simple", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)

	// operator 用数字 userId（BIGINT 列场景）
	inst, err := eng.StartProcessInstanceByID(context.Background(), def.ID, "123",
		map[string]interface{}{"f_title": "结算单", "u_deptId": "D01"})
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	doing, _ := repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"123"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "123")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "123",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeApply)}); err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	doing, _ = repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"leader"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "leader")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "leader",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeAgree)}); err != nil {
		t.Fatalf("task1 failed: %v", err)
	}

	var createUser, applyUser int64
	err = db.QueryRow("SELECT create_user, apply_user_id FROM biz_settle").Scan(&createUser, &applyUser)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if createUser != 123 || applyUser != 123 {
		t.Fatalf("BIGINT user column mismatch: create_user=%d apply_user_id=%d", createUser, applyUser)
	}
}

// ─── 1.8.0 SYNC 同步演进 ───────────────────────────────────────────────────────

// registerSyncFlow 注入 SYNC 模式：persistMode + task1 字段权限 + 结束节点改名 finish
func registerSyncFlow(repo *memory.Repository, tableName string) *model.ProcessDefine {
	data, err := os.ReadFile(filepath.Join(flowsutil.Dir(), "01-simple.json"))
	if err != nil {
		panic(err.Error())
	}
	content := string(data)
	// issues/62：共享 flow 自带 field（PERMISSION_*）→ 先移除，避免与下方注入重复键（Go JSON 后者覆盖前者）
	fieldRe := regexp.MustCompile(`,\s*"field":\s*\{[^}]*\}`)
	content = fieldRe.ReplaceAllString(content, "")
	content = strings.ReplaceAll(content, `"type": "approval"`,
		`"type": "approval", "relTableName": "`+tableName+`", "persistMode": "SYNC"`)
	content = strings.ReplaceAll(content, `"assignee": "leader"`,
		`"assignee": "leader", "field": {"PERMISSION_f_title": 1, "PERMISSION_amount": 2}`)
	content = strings.ReplaceAll(content, `"id": "end"`, `"id": "finish"`)
	content = strings.ReplaceAll(content, `"targetNodeId": "end"`, `"targetNodeId": "finish"`)
	def := &model.ProcessDefine{ID: 2, Name: "simple", DisplayName: "01-simple.json", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)
	return def
}

func newSyncDB(t *testing.T) (*sql.DB, *persist.JdbcDynamicTableWriter) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE biz_sync (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT,
		amount REAL,
		opinion TEXT,
		apply INTEGER,
		task1 INTEGER,
		finish INTEGER,
		process_instance_id INTEGER,
		apply_user_id TEXT,
		apply_dept_id TEXT,
		create_time TEXT,
		create_user TEXT,
		update_time TEXT,
		update_user TEXT,
		is_deleted INTEGER
	)`)
	if err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	return db, persist.NewJdbcDynamicTableWriter(db)
}

// ⑥ SYNC 全链路：发起 INSERT → apply 推进 → task1（权限过滤 + tf_ + 状态）→ 结束定稿
func TestSyncModeFullCycle(t *testing.T) {
	repo := memory.New()
	db, w := newSyncDB(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})
	registerSyncFlow(repo, "biz_sync")

	// ① 发起 → INSERT（title/amount）
	inst, err := eng.StartProcessInstanceByID(context.Background(), 2, "user1",
		map[string]interface{}{"f_title": "年假申请", "f_amount": 800.0, "u_deptId": "D01"})
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	// ② apply 完成 → UPDATE（apply 状态=10）
	doing, _ := repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"user1"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "user1")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "user1",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeApply)}); err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	var apply int
	if err := db.QueryRow("SELECT apply FROM biz_sync").Scan(&apply); err != nil {
		t.Fatalf("query apply failed: %v", err)
	}
	if apply != 10 {
		t.Fatalf("apply state mismatch: %d", apply)
	}
	// ③ task1（leader）→ UPDATE：title 只读不更新 / amount 可编辑更新 / opinion(tf_) / task1=10 / finish=20
	doing, _ = repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"leader"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "leader")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "leader",
		map[string]interface{}{
			engine.KeySubmitType: int(model.SubmitTypeAgree),
			"tf_opinion":         "同意",
			"f_title":            "修改标题",
			"f_amount":           999.0,
		}); err != nil {
		t.Fatalf("task1 failed: %v", err)
	}
	var title, opinion string
	var amount float64
	var task1, finish int
	if err := db.QueryRow("SELECT title, amount, opinion, task1, finish FROM biz_sync").
		Scan(&title, &amount, &opinion, &task1, &finish); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if title != "年假申请" {
		t.Fatalf("readonly field updated: title=%s", title)
	}
	if amount != 999.0 {
		t.Fatalf("editable field not updated: amount=%v", amount)
	}
	if opinion != "同意" {
		t.Fatalf("tf_ redundant not persisted: opinion=%s", opinion)
	}
	if task1 != 10 {
		t.Fatalf("task1 state mismatch: %d", task1)
	}
	if finish != 20 {
		t.Fatalf("finish state mismatch: %d", finish)
	}
}

// ⑦ SYNC 驳回：结束定稿最终状态 REJECT=45，数据不丢
func TestSyncModeReject(t *testing.T) {
	repo := memory.New()
	db, w := newSyncDB(t)
	defer db.Close()
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})
	registerSyncFlow(repo, "biz_sync")

	inst, err := eng.StartProcessInstanceByID(context.Background(), 2, "user1",
		map[string]interface{}{"f_title": "驳回单", "u_deptId": "D01"})
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	doing, _ := repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"user1"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "user1")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "user1",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeApply)}); err != nil {
		t.Fatalf("apply failed: %v", err)
	}
	doing, _ = repo.FindDoingTasks(context.Background(), inst.ID, nil)
	repo.AddTaskActor(context.Background(), doing[0].ID, []string{"leader"})
	doing[0].ActorIDs = append(doing[0].ActorIDs, "leader")
	if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "leader",
		map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeReject)}); err != nil {
		t.Fatalf("task1 failed: %v", err)
	}

	var title string
	var finish int
	var createUser string
	if err := db.QueryRow("SELECT title, finish, create_user FROM biz_sync").
		Scan(&title, &finish, &createUser); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if title != "驳回单" {
		t.Fatalf("reject row lost: title=%s", title)
	}
	if finish != 45 {
		t.Fatalf("reject final state mismatch: %d", finish)
	}
	if createUser != "user1" {
		t.Fatalf("create_user mismatch: %s", createUser)
	}
}

// ─── 测试辅助（与 engine_test 同构） ──────────────────────────────────────────

type testUserProv struct{}

func (p *testUserProv) GetUser(userID string) (*model.UserInfo, error) {
	return &model.UserInfo{UserID: userID, RealName: "用户" + userID, DeptID: "D01", DeptName: "测试部门", PostID: "P01", PostName: "测试岗位"}, nil
}

type testIDGen struct{ n int64 }

func (g *testIDGen) NextID() int64 { g.n++; return g.n }

type testExprEval struct{}

func (e *testExprEval) Eval(expr string, vars map[string]interface{}) (interface{}, error) {
	return false, nil
}

// ⑧ issues/26：办理提交被拒字段（只读/隐藏）不入变量——下游无权限节点无法绕过上游只读
func TestSyncPermBypass(t *testing.T) {
	repo := memory.New()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	defer db.Close()
	db.Exec(`CREATE TABLE biz_perm3 (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT, amount REAL,
		apply INTEGER, approve1 INTEGER, approve2 INTEGER, finish INTEGER,
		process_instance_id INTEGER,
		create_user TEXT, is_deleted INTEGER
	)`)
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	content := `{"name": "perm3", "displayName": "权限绕过验证", "type": "approval",
		"relTableName": "biz_perm3", "persistMode": "SYNC",
		"nodes": [
			{"id": "start", "type": "snaker:start", "properties": {}, "text": {"value": "开始"}},
			{"id": "apply", "type": "snaker:task", "properties": {"assignee": "applicant", "taskType": 0, "performType": 0}, "text": {"value": "发起申请"}},
			{"id": "approve1", "type": "snaker:task", "properties": {"assignee": "leader1", "taskType": 0, "performType": 0, "field": {"PERMISSION_f_title": 1, "PERMISSION_amount": 2}}, "text": {"value": "审批一"}},
			{"id": "approve2", "type": "snaker:task", "properties": {"assignee": "leader2", "taskType": 0, "performType": 0}, "text": {"value": "审批二"}},
			{"id": "finish", "type": "snaker:end", "properties": {}, "text": {"value": "结束"}}
		],
		"edges": [
			{"id": "e0", "sourceNodeId": "start", "targetNodeId": "apply", "properties": {}},
			{"id": "e1", "sourceNodeId": "apply", "targetNodeId": "approve1", "properties": {}},
			{"id": "e2", "sourceNodeId": "approve1", "targetNodeId": "approve2", "properties": {}},
			{"id": "e3", "sourceNodeId": "approve2", "targetNodeId": "finish", "properties": {}}
		]}`
	def := &model.ProcessDefine{ID: 2, Name: "perm3", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)

	inst, err := eng.StartProcessInstanceByID(context.Background(), 2, "user1",
		map[string]interface{}{"f_title": "原始标题", "f_amount": 800.0, "u_deptId": "D01"})
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	completeNamed := func(name, actor string, args map[string]interface{}) {
		doing, _ := repo.FindDoingTasks(context.Background(), inst.ID, nil)
		for _, d := range doing {
			if d.TaskName == name {
				repo.AddTaskActor(context.Background(), d.ID, []string{actor})
				d.ActorIDs = append(d.ActorIDs, actor)
				if _, err := eng.ExecuteProcessTask(context.Background(), d.ID, actor, args); err != nil {
					t.Fatalf("%s failed: %v", name, err)
				}
				return
			}
		}
		t.Fatalf("task %s not found", name)
	}
	completeNamed("apply", "user1", map[string]interface{}{engine.KeySubmitType: 0})
	// approve1 只读 title，提交 TRY_HACK → 引擎入口过滤 → 不入变量 → 不落库
	completeNamed("approve1", "leader1",
		map[string]interface{}{engine.KeySubmitType: 1, "f_title": "TRY_HACK"})
	// approve2 无权限声明——变量无 TRY_HACK，title 保持原值
	completeNamed("approve2", "leader2",
		map[string]interface{}{engine.KeySubmitType: 1, "f_amount": 999.0})

	var title string
	var amount float64
	var approve1, approve2, finish int
	if err := db.QueryRow("SELECT title, amount, approve1, approve2, finish FROM biz_perm3").
		Scan(&title, &amount, &approve1, &approve2, &finish); err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if title != "原始标题" {
		t.Fatalf("readonly bypass: title=%s", title)
	}
	if amount != 999.0 {
		t.Fatalf("editable not updated: amount=%v", amount)
	}
	if approve1 != 10 || approve2 != 10 || finish != 20 {
		t.Fatalf("state mismatch: %d/%d/%d", approve1, approve2, finish)
	}
}

// ⑨ issues/34：定义级拦截器（postInterceptors 声明 + 注册表按名解析，未声明不触发）
func TestDefineLevelInterceptor(t *testing.T) {
	repo := memory.New()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	defer db.Close()
	db.Exec(`CREATE TABLE biz_decl (
		id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT,
		process_instance_id INTEGER, is_deleted INTEGER
	)`)
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	// 注册表挂载（定义级）
	eng.SetExtensions(&engine.Extensions{Interceptors: nil,
		InterceptorRegistry: map[string]engine.FlowInterceptor{"persist": ic}})

	loadFlow := func(name, table, declared string) *model.ProcessDefine {
		content := fmt.Sprintf(`{"name": %q, "displayName": %q, "type": "approval",
			"relTableName": %q, "persistMode": "SYNC", "postInterceptors": %q,
			"nodes": [{"id": "start", "type": "snaker:start", "properties": {}, "text": {"value": "开始"}},
			          {"id": "finish", "type": "snaker:end", "properties": {}, "text": {"value": "结束"}}],
			"edges": [{"id": "e0", "sourceNodeId": "start", "targetNodeId": "finish", "properties": {}}]}`, name, name, table, declared)
		return &model.ProcessDefine{ID: 0, Name: name, Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	}
	d1 := loadFlow("decl1", "biz_decl", "persist")
	repo.AddDefine(d1)
	if _, err := eng.StartProcessInstanceByID(context.Background(), d1.ID, "user1",
		map[string]interface{}{"f_title": "声明流程"}); err != nil {
		t.Fatalf("start failed: %v", err)
	}
	var n int
	db.QueryRow("SELECT COUNT(1) FROM biz_decl").Scan(&n)
	if n != 1 {
		t.Fatalf("声明了拦截器的流程应落库: %d", n)
	}
	d2 := loadFlow("decl2", "biz_decl", "")
	repo.AddDefine(d2)
	if _, err := eng.StartProcessInstanceByID(context.Background(), d2.ID, "user2",
		map[string]interface{}{"f_title": "未声明流程"}); err != nil {
		t.Fatalf("start2 failed: %v", err)
	}
	db.QueryRow("SELECT COUNT(1) FROM biz_decl").Scan(&n)
	if n != 1 {
		t.Fatalf("未声明拦截器的流程不应落库: %d", n)
	}
}

// ⑨.1 issues/60：定义级声明未注册 → 显式报错（不静默跳过）
func TestDeclaredInterceptorMissingRegistry(t *testing.T) {
	repo := memory.New()
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: nil,
		InterceptorRegistry: map[string]engine.FlowInterceptor{}})

	content := fmt.Sprintf(`{"name": "ghost", "displayName": "幽灵拦截器", "type": "approval",
		"relTableName": "biz_ghost", "persistMode": "SYNC", "postInterceptors": "com.xxx.GhostInterceptor",
		"nodes": [{"id": "start", "type": "snaker:start", "properties": {}, "text": {"value": "开始"}},
		          {"id": "finish", "type": "snaker:end", "properties": {}, "text": {"value": "结束"}}],
		"edges": [{"id": "e0", "sourceNodeId": "start", "targetNodeId": "finish", "properties": {}}]}`)
	def := &model.ProcessDefine{ID: 0, Name: "ghost", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)
	_, err := eng.StartProcessInstanceByID(context.Background(), def.ID, "user1",
		map[string]interface{}{"f_title": "幽灵流程"})
	if err == nil {
		t.Fatalf("声明未注册的拦截器应显式报错")
	}
	if !strings.Contains(err.Error(), "未注册") {
		t.Fatalf("错误应含未注册提示: %v", err)
	}
}

// ⑪ issues/60：注册助手 RegisterMeta（字典 1 项 / 全名 / 显示名 / post 组 / 二次注册追加）
func TestRegisterMeta(t *testing.T) {
	reg := metadata.NewHandlerRegistry()
	persist.RegisterMeta(reg)
	metas := reg.ListHandlers("FlowInterceptor")
	if len(metas) != 1 {
		t.Fatalf("注册后 FlowInterceptor 应为 1 项: %d", len(metas))
	}
	m := metas[0]
	if m.ClassName != "com.mldong.jeeflow.persist.interceptor.PersistPostInterceptor" {
		t.Fatalf("className 应为全名: %s", m.ClassName)
	}
	if m.DisplayName != "业务数据自动入库" || m.Group != "post" || m.Order != 0 {
		t.Fatalf("meta 不匹配: %+v", m)
	}
	// 二次注册追加（同名覆盖语义，与 Java 一致）
	persist.RegisterMeta(reg)
	if n := len(reg.ListHandlers("FlowInterceptor")); n != 2 {
		t.Fatalf("二次注册应追加为 2 项: %d", n)
	}
}

// ⑩ issues/30/31：facade 顶层 JSON + listByType + bizData
func TestFacadeListByTypeAndTopLevelJSON(t *testing.T) {
	repo := memory.New()
	ext := memory.NewExt()
	_ = ext.SaveDesign(context.Background(), &model.ProcessDesign{ID: 1, Name: "old", DisplayName: "旧名", Type: "approval"})
	_ = ext.SaveDesign(context.Background(), &model.ProcessDesign{ID: 2, Name: "old2", DisplayName: "旧名2", Type: "approval"})
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	fac := facade.New(eng, repo, ext)

	// 顶层 JSON 保存（无 content）——issue 31
	r := fac.Flow("processDesign/updateDefine", map[string]interface{}{
		"processDesignId": int64(1), "operator": "user1",
		"name": "topjson", "displayName": "顶层JSON", "type": "approval",
		"relTableName": "biz_top", "nodes": []interface{}{}, "edges": []interface{}{}})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	d1, _ := ext.FindDesignByID(context.Background(), 1)
	if d1.Name != "topjson" {
		t.Fatalf("设计 name 未同步: %v", d1.Name)
	}
	his1, _ := ext.ListDesignHis(context.Background(), 1)
	if len(his1) == 0 || !strings.Contains(string(his1[0].Content), `"nodes"`) {
		t.Fatalf("顶层 JSON 应序列化为内容快照")
	}
	// issues/261：listByType 只出「有启用定义」的设计——updateDefine 不落 wf_process_define，
	// 必须先 deploy 让 name=topjson 有 state=1 定义，否则该 item（及其空组）都不出现。
	if r := fac.Flow("processDesign/deploy", map[string]interface{}{"id": int64(1), "operator": "user1"}); codeOf(r) != 0 {
		t.Fatalf("deploy(topjson) failed: %v", r)
	}
	// listByType——issue 30
	r = fac.Flow("processDesign/listByType", map[string]interface{}{})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	// issues/58 E30：出口统一 map[string]interface{}（值 []interface{}，id 字符串化）
	groups, _ := r["data"].(map[string]interface{})
	approvalAny, _ := groups["approval"].([]interface{})
	if len(approvalAny) == 0 {
		t.Fatalf("应含 approval 分组: %v", groups)
	}
	found := false
	for _, it := range approvalAny {
		item, _ := it.(map[string]interface{})
		if item["name"] == "topjson" {
			found = true
		}
	}
	if !found {
		t.Fatalf("分组应含 topjson: %v", approvalAny)
	}
	// bizData：未注册 → 报错；注册后回显
	// 先部署真实流程（01-simple + relTableName）
	simple, _ := os.ReadFile(filepath.Join(flowsutil.Dir(), "01-simple.json"))
	content := strings.ReplaceAll(string(simple), `"type": "approval"`, `"type": "approval", "relTableName": "biz_top"`)
	r = fac.Flow("processDesign/updateDefine", map[string]interface{}{
		"processDesignId": int64(2), "operator": "user1", "content": content})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	r = fac.Flow("processDesign/deploy", map[string]interface{}{"id": int64(2), "operator": "user1"})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	defineID := r["data"].(map[string]interface{})["processDefineId"]
	r = fac.Flow("processInstance/startAndExecute", map[string]interface{}{
		"processDefineId": defineID, "operator": "user1", "f_title": "x"})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	instID := r["data"].(map[string]interface{})["processInstanceId"]
	r = fac.Flow("processInstance/bizData", map[string]interface{}{"processInstanceId": instID})
	if codeOf(r) == 0 {
		t.Fatalf("未注册 reader 应报错: %v", r)
	}
	fac.SetMetaReader(&mockMetaReader{})
	r = fac.Flow("processInstance/bizData", map[string]interface{}{"processInstanceId": instID})
	if codeOf(r) != 0 {
		t.Fatalf("flow failed: %v", r)
	}
	if r["data"].(map[string]interface{})["tableName"] != "biz_top" {
		t.Fatalf("bizData 表名错误: %v", r)
	}
}

func codeOf(r map[string]interface{}) int {
	if c, ok := r["code"].(int); ok {
		return c
	}
	if f, ok := r["code"].(float64); ok {
		return int(f)
	}
	return -1
}

type mockMetaReader struct{}

func (m *mockMetaReader) ReadByProcessInstance(tableName string, processInstanceID interface{}) (interface{}, error) {
	return map[string]interface{}{"tableName": tableName, "title": "业务数据"}, nil
}

// ─── 缺表静默（owner 2026-11-03 拍板）＋ issues/169 边界 ───────────────────────

// registerArchiveFlowAt 只注入 relTableName（ARCHIVE 缺省），用于缺表/约束两条腿
func registerArchiveFlowAt(repo *memory.Repository, tableName string) *model.ProcessDefine {
	data, err := os.ReadFile(filepath.Join(flowsutil.Dir(), "01-simple.json"))
	if err != nil {
		panic(err.Error())
	}
	content := replaceFirst(string(data), `"type": "approval"`,
		`"type": "approval", "relTableName": "`+tableName+`"`)
	def := &model.ProcessDefine{ID: 1, Name: "simple", DisplayName: "01-simple.json", Type: "approval", State: 1, Version: 1, Content: []byte(content)}
	repo.AddDefine(def)
	return def
}

// runFlowNoPanic 跑完整流程，并把"不应出现的 panic"转成测试失败
func runFlowNoPanic(t *testing.T, eng *engine.EngineImpl, repo *memory.Repository, defineID int64) (inst *model.ProcessInstance) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("缺表应静默跳过（owner 2026-11-03 拍板：不写/不报错/不阻断），实得 panic: %v", r)
		}
	}()
	return runFlow(t, eng, repo, defineID, true)
}

// emptyDB 开一个空 SQLite（不建任何业务表）——"表本来就不存在"这一档
func emptyDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite failed: %v", err)
	}
	return db
}

// ⑩ ARCHIVE 腿：relTableName 指向不存在的表 → 不 panic、不报错、实例走到终态、零写入
func TestMissingTableSilentSkipArchive(t *testing.T) {
	repo := memory.New()
	db := emptyDB(t)
	defer db.Close()
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerArchiveFlowAt(repo, "biz_absent")
	inst := runFlowNoPanic(t, eng, repo, def.ID)

	got, err := repo.FindInstanceByID(context.Background(), inst.ID)
	if err != nil || got == nil {
		t.Fatalf("读回实例 %d: %v", inst.ID, err)
	}
	if got.State != model.InstanceStateDone {
		t.Fatalf("缺表不该阻断流程：实例应走到终态 %d，实得 %d", model.InstanceStateDone, got.State)
	}
	// 主判据是"没报错"；本表本就不存在，任何写入都无从谈起（下方再确认它仍然不存在）
	var n int
	if err := db.QueryRow("SELECT COUNT(1) FROM biz_absent").Scan(&n); err == nil {
		t.Fatalf("不该凭空建出业务表，rows=%d", n)
	}
}

// ⑪ SYNC 腿：发起 INSERT → 任务推进 → 结束定稿全程缺表 ⇒ 同样静默，流程照常走完
func TestMissingTableSilentSkipSync(t *testing.T) {
	repo := memory.New()
	db := emptyDB(t)
	defer db.Close()
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})
	registerSyncFlow(repo, "biz_absent_sync") // relTableName 未建表

	inst := func() (inst *model.ProcessInstance) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("SYNC 缺表应静默跳过，实得 panic: %v", r)
			}
		}()
		i, err := eng.StartProcessInstanceByID(context.Background(), 2, "user1",
			map[string]interface{}{"f_title": "缺表单", "f_amount": 800.0, "u_deptId": "D01"})
		if err != nil {
			t.Fatalf("缺表不该阻断发起: %v", err)
		}
		doing, _ := repo.FindDoingTasks(context.Background(), i.ID, nil)
		repo.AddTaskActor(context.Background(), doing[0].ID, []string{"user1"})
		doing[0].ActorIDs = append(doing[0].ActorIDs, "user1")
		if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "user1",
			map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeApply)}); err != nil {
			t.Fatalf("缺表不该阻断 apply: %v", err)
		}
		doing, _ = repo.FindDoingTasks(context.Background(), i.ID, nil)
		repo.AddTaskActor(context.Background(), doing[0].ID, []string{"leader"})
		doing[0].ActorIDs = append(doing[0].ActorIDs, "leader")
		if _, err = eng.ExecuteProcessTask(context.Background(), doing[0].ID, "leader",
			map[string]interface{}{engine.KeySubmitType: int(model.SubmitTypeAgree)}); err != nil {
			t.Fatalf("缺表不该阻断定稿: %v", err)
		}
		return i
	}()
	got, err := repo.FindInstanceByID(context.Background(), inst.ID)
	if err != nil || got == nil {
		t.Fatalf("读回实例 %d: %v", inst.ID, err)
	}
	if got.State != model.InstanceStateDone {
		t.Fatalf("实例应走到终态 %d，实得 %d", model.InstanceStateDone, got.State)
	}
}

// ⑫ 边界（issues/169 不因本次放宽）：表存在、但数据违反约束 ⇒ 仍然 panic
func TestExistingTableConstraintViolationStillPanics(t *testing.T) {
	repo := memory.New()
	db := emptyDB(t)
	defer db.Close()
	// 表在：amount 列带 CHECK；runFlow 传 f_amount=800 ⇒ 插入必违反约束
	if _, err := db.Exec(`CREATE TABLE biz_strict (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		title TEXT,
		amount REAL CHECK (amount > 1000),
		process_instance_id INTEGER,
		apply_user_id TEXT,
		apply_dept_id TEXT,
		create_time TEXT,
		create_user TEXT,
		update_time TEXT,
		update_user TEXT,
		is_deleted INTEGER
	)`); err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	w := persist.NewJdbcDynamicTableWriter(db)
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerArchiveFlowAt(repo, "biz_strict")
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("表存在但写入违反约束必须 panic（issues/169：不得静默丢写错）")
			}
			msg := fmt.Sprint(r)
			t.Logf("panic 原文：%s", msg)
			for _, want := range []string{"业务表写入失败", "biz_strict", "constraint"} {
				if !strings.Contains(msg, want) {
					t.Fatalf("panic 文案应含 %q，实得 %q", want, msg)
				}
			}
		}()
		runFlow(t, eng, repo, def.ID, true)
	}()
	var n int
	if err := db.QueryRow("SELECT COUNT(1) FROM biz_strict").Scan(&n); err != nil {
		t.Fatalf("count failed: %v", err)
	}
	if n != 0 {
		t.Fatalf("写失败不该留下半行，rows=%d", n)
	}
}

// ⑬ 边界：探测本身失败（不是缺表，如连接/权限）⇒ 仍按原档 panic，保留 169 的可观测性
type failProbeWriter struct {
	*persist.JdbcDynamicTableWriter
}

func (f *failProbeWriter) TableExists(ctx context.Context, tableName string) (bool, error) {
	return false, fmt.Errorf("probe connection refused")
}

func TestProbeFailureStillPanics(t *testing.T) {
	repo := memory.New()
	db := emptyDB(t)
	defer db.Close()
	w := &failProbeWriter{JdbcDynamicTableWriter: persist.NewJdbcDynamicTableWriter(db)}
	ic := persist.NewPersistPostInterceptor(w, repo.FindDefineByID)
	eng := engine.New(repo, &testUserProv{}, &testIDGen{}, &testExprEval{})
	eng.SetExtensions(&engine.Extensions{Interceptors: []engine.FlowInterceptor{ic}})

	def := registerArchiveFlowAt(repo, "biz_probe")
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatal("探测失败（非缺表）必须 panic——不得把连接/权限错误当成缺表吞掉")
			}
			msg := fmt.Sprint(r)
			t.Logf("panic 原文：%s", msg)
			if !strings.Contains(msg, "probe connection refused") {
				t.Fatalf("panic 应带探测错误原文，实得 %q", msg)
			}
		}()
		runFlow(t, eng, repo, def.ID, true)
	}()
}
