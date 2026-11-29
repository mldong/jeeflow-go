// Package jdbc 提供 ProcessRepository 的 JDBC 参考实现。
//
// 对齐 规范 05「事务约定」节 事务约定：仓储方法接收 ctx，WithTx 把事务连接绑定到 ctx，
// 同事务内所有仓储调用走同一连接；无事务上下文时回退为独立连接。
// 引擎核心零依赖，本包依赖 database/sql（stdlib）+ 驱动（调用方引入）。
// 占位符统一 `?`，New 时按驱动自动转换（mysql → `?` 原生；pgx → `$n`），
// 与 Python/Node 的 convert_placeholder 同一约定。
// 建表 SQL 各语言自带（repository/jdbc/schema/schema-<db>.sql；维护者改
// jeeflow-java 仓 resources 后用 jeeflow-hub/scripts/sync-schema.sh 分发）。
package jdbc

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mldong/jeeflow-go/model"
	"github.com/mldong/jeeflow-go/spi"
)

// ─── 可空列 Scan 兼容（MySQL 可空列 NULL → 零值）──────────────────────────────
// database/sql 对 NULL 直接 Scan 到 *string / *time.Time 报错
// （"converting NULL to string is unsupported"）——引擎 sqlite 自测未覆盖 NULL
// 场景，集成 mldong（go-sql-driver，mldong-plus 库审计字段可空）时暴露。
// 包装类型接收后写入目标，NULL → 零值。待引擎正式 issues 闭环。

// nullStrScan 可空字符串列（NULL → ""）
type nullStrScan struct{ dst *string }

func (n *nullStrScan) Scan(v interface{}) error {
	if v == nil {
		*n.dst = ""
		return nil
	}
	switch t := v.(type) {
	case []byte:
		*n.dst = string(t)
	case string:
		*n.dst = t
	case int64:
		*n.dst = strconv.FormatInt(t, 10)
	case float64:
		*n.dst = strconv.FormatFloat(t, 'f', -1, 64)
	case time.Time:
		*n.dst = t.Format("2006-01-02 15:04:05")
	default:
		*n.dst = fmt.Sprint(t)
	}
	return nil
}

// nullStrToPtr 可空字符串列 → *string（NULL → nil，不投成 ""）。
// 出口形状对齐 jeeflow-java（rs.getString 对 NULL 返回 Java null → JSON null）；
// 遵 spec 06 §2.4「可空列合法出口为 null/缺键，” 违规」。用于分页行 DTO 的可空列。
func nullStrToPtr(ns sql.NullString) *string {
	if !ns.Valid {
		return nil
	}
	s := ns.String
	return &s
}

// nullTimeScan 可空时间列（NULL → 零值 time.Time）
type nullTimeScan struct{ dst *time.Time }

func (n *nullTimeScan) Scan(v interface{}) error {
	if v == nil {
		*n.dst = time.Time{}
		return nil
	}
	switch t := v.(type) {
	case time.Time:
		*n.dst = t
	case []byte:
		parsed, err := time.ParseInLocation("2006-01-02 15:04:05", string(t), time.Local)
		if err != nil {
			return err
		}
		*n.dst = parsed
	default:
		return fmt.Errorf("unsupported type for nullTimeScan: %T", v)
	}
	return nil
}

// nullTimePtrScan 可空时间指针列（NULL → 保持 nil）——Go 1.22+ 的 sql.NullTime.Scan
// 对 []byte 直接报错（issues/37 遗留：parseTime=false 下 expire/finish 等列全挂），
// 引擎侧统一用本包装。
type nullTimePtrScan struct{ dst **time.Time }

func (n *nullTimePtrScan) Scan(v interface{}) error {
	if v == nil {
		*n.dst = nil
		return nil
	}
	var t time.Time
	if err := (&nullTimeScan{&t}).Scan(v); err != nil {
		return err
	}
	*n.dst = &t
	return nil
}

// txKey 是 context 中事务连接的键
type txKey struct{}

// Repository 是 ProcessRepository 的 JDBC 实现。
type Repository struct {
	db         *sql.DB
	idGen      spi.IDGenerator
	phStyle    string // "?" 原生 / "$n"（PostgreSQL）
	driverName string // 驱动类型名（字符串匹配；LockInstance 判 SQLite 单写者用）
	// statsClock 逾期判据的时间来源；nil ⇒ time.Now。
	// issues/125：SQL 里的 NOW() 取的是**数据库会话时区**那把钟（一个 SET time_zone 就平移 8 小时），
	// 而 expire_time 是引擎钟写进去的裸墙钟 ⇒ 两把钟。这里把 now 收回引擎侧，SQL 文本不再出现时间函数。
	// 与 memory 仓 `StatsPendingAndOverdueCount` 用的同一把（`time.Now()`）。
	statsClock func() time.Time
}

// New 构造仓储（db 由调用方创建，支持连接池）。
// 关系表（task_actor / cc_instance）主键使用内置时间戳生成器；
// 需要自定义（如雪花）时用 NewWithIDGen。
// 占位符风格按驱动自动检测（mysql → `?`；pgx 等 → `$n`）。
func New(db *sql.DB) *Repository {
	return &Repository{db: db, idGen: &tsIDGen{}, phStyle: detectPlaceholder(db), driverName: fmt.Sprintf("%T", db.Driver())}
}

// NewWithIDGen 构造仓储并注入 ID 生成器（占位符风格同样自动检测）。
func NewWithIDGen(db *sql.DB, idGen spi.IDGenerator) *Repository {
	return &Repository{db: db, idGen: idGen, phStyle: detectPlaceholder(db), driverName: fmt.Sprintf("%T", db.Driver())}
}

// LockInstance 实例级事务排他保护（spec 04 · 并发保护）：对实例行加 SELECT … FOR UPDATE，
// 锁随最外层 COMMIT/ROLLBACK 释放。必须在 WithTx 内调用；无事务上下文时行锁随语句即释放，
// 这里直接跳过（引擎侧此时只有进程内互斥，不得宣称跨进程保护）。SQLite 单写者，无需行锁。
func (r *Repository) LockInstance(ctx context.Context, instanceID int64) error {
	if instanceID == 0 || strings.Contains(r.driverName, "sqlite") {
		return nil
	}
	if _, ok := ctx.Value(txKey{}).(*sql.Tx); !ok {
		return nil
	}
	var id int64
	err := r.conn(ctx).QueryRowContext(ctx,
		r.ph("SELECT id FROM wf_process_instance WHERE id = ? FOR UPDATE"), instanceID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // 实例不存在由调用方既有判据报错，这里不新造失败面
	}
	return err
}

// statsNow 取统计判据用的"现在"（引擎进程钟）。默认 time.Now，测试可经 statsClock 注入固定值。
// 每次统计调用只取一次，pending/overdue 两半用同一个值——同一条 SQL 里混两把钟是 issues/125 的病根。
func (r *Repository) statsNow() time.Time {
	if r.statsClock != nil {
		return r.statsClock()
	}
	return time.Now()
}

// detectPlaceholder 按驱动类型名推断占位符风格（零驱动依赖，字符串匹配）
func detectPlaceholder(db *sql.DB) string {
	name := fmt.Sprintf("%T", db.Driver())
	switch {
	case strings.Contains(name, "mysql"):
		return "?"
	case strings.Contains(name, "pgx"), strings.Contains(name, "stdlib"):
		return "$n"
	default:
		return "?"
	}
}

// ConvertPlaceholder 把 SQL 的统一 `?` 占位符转换为目标风格（与 Python/Node 同一约定）。
// style: "?" 原样返回；"$n" 按出现顺序编号（$1, $2, ...）。
func ConvertPlaceholder(sql, style string) string {
	if style != "$n" {
		return sql
	}
	var b strings.Builder
	n := 0
	for _, r := range sql {
		if r == '?' {
			n++
			b.WriteString(fmt.Sprintf("$%d", n))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// ph 转换当前仓储占位符风格
func (r *Repository) ph(sql string) string {
	return ConvertPlaceholder(sql, r.phStyle)
}

// repeatPh 生成 n 个 `?` 占位符（用于 IN 列表）
func repeatPh(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// tsIDGen 对齐 Java 默认 nextId：时间戳毫秒 + 同毫秒内递增序号
type tsIDGen struct {
	lastMillis int64
	seq        int
}

func (g *tsIDGen) NextID() int64 {
	now := time.Now().UnixMilli()
	if now == g.lastMillis {
		g.seq++
	} else {
		g.lastMillis = now
		g.seq = 0
	}
	return now*1000 + int64(g.seq)
}

// WithTx 开启事务并把事务连接绑定到 ctx，回调内所有仓储方法走同一连接（规范 05「事务约定」节）。
//
// 嵌套语义（audit8 R9 145-3，spec/12 §12.2 归属面）：ctx 中已有活动事务时**并入**——
// 不双开连接、不重复 BEGIN，提交/回滚归最外层；内层回调错误原样外抛由最外层回滚连坐。
// 反向不成立：已有事务不得拒绝开启业务动作（required 语义，spec 12 §12.2）。
//
// panic 兜底（spec/12 §12.2 硬义务①的 Go 对应物）：回调 panic 或未到 Commit 的任一提前
// 返回路径都经 defer 回滚——旧形状在 panic 时既不 Commit 也不 Rollback，事务连接被
// 永久占住（锁不释放）；重复 Rollback 是 no-op，安全。
func (r *Repository) WithTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := ctx.Value(txKey{}).(*sql.Tx); ok {
		return fn(ctx) // 已在事务中 ⇒ 并入最外层（提交/回滚归它，afterCommit 登记表也归它）
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st := &txState{tx: tx}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback() // panic / 提前返回兜底；已提交后为 no-op
			st.discard()      // audit8 R77：回滚 ⇒ 提交后腿整批丢弃（监听器不得看到未提交的世界）
		}
	}()
	ctx = context.WithValue(context.WithValue(ctx, txKey{}, tx), stateKey{}, st)
	if err := fn(ctx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	st.fire(noTx{ctx}) // 提交后腿走无事务 ctx ⇒ 与 java「事务线程提交后反查」同形，不再占着已提交的连接
	return nil
}

// ─── 提交后腿（audit8 R77 读法一，issues/234 §4.3／spec12 §12.3.1）───────────────
//
// 契约下限＝"监听器看到的世界＝已提交"由**监听器侧**承担：引擎在事务内发起派发，但把派发
// 交给这条通道登记 ⇒ 提交后执行、回滚丢弃；不在事务中（或宿主模板没接门面）⇒ 立即执行，
// 行为与上一版逐字一致。php 侧 R25（issues/191）已按同一形状收口，本栈是其 Go 对应物。

// stateKey 挂最外层事务的提交后腿登记表（txKey 只放连接本身，保持既有取值语义不变）
type stateKey struct{}

type txState struct {
	mu   sync.Mutex
	tx   *sql.Tx
	cbs  []func(context.Context)
	done bool
}

func (s *txState) add(fn func(context.Context)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	s.cbs = append(s.cbs, fn)
}

func (s *txState) fire(ctx context.Context) {
	s.mu.Lock()
	cbs := s.cbs
	s.cbs, s.done = nil, true
	s.mu.Unlock()
	for _, cb := range cbs {
		cb(ctx)
	}
}

func (s *txState) discard() {
	s.mu.Lock()
	s.cbs, s.done = nil, true
	s.mu.Unlock()
}

// noTx 屏蔽 txKey 的 ctx 包装：提交后连接已释放，回调里的仓储调用必须走池连接而非旧事务连接
type noTx struct{ context.Context }

func (c noTx) Value(k any) any {
	if _, ok := k.(txKey); ok {
		return nil
	}
	return c.Context.Value(k)
}

// AfterCommit 登记"提交后执行"的回调。
// 返回值＝是否真登记进活动事务；false（不在事务中）⇒ 调用方**自己立即执行**（兼容旧行为）。
// 嵌套 WithTx 由最外层持有登记表（内层 ctx 已带 stateKey），提交/回滚都归最外层。
func (r *Repository) AfterCommit(ctx context.Context, fn func(ctx context.Context)) bool {
	st, ok := ctx.Value(stateKey{}).(*txState)
	if !ok {
		return false
	}
	st.add(fn)
	return true
}

// TxFromContext 返回 ctx 中绑定的事务连接（WithTx 绑定后对同包所有仓储可见：
// 主仓/扩展仓共用 txKey）；未在事务中 ok=false。
// 供集成层将事务感知能力递给同连接的非仓储写腿（如 persist 的 JdbcDynamicTableWriter，
// audit8 R9 C99 ⑥）——透出的是规范机制本身（spec 12 §12.3 Go 行登记 shape），不是新通道。
func TxFromContext(ctx context.Context) (*sql.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(*sql.Tx)
	return tx, ok
}

// execer / queryer 抽象：事务连接与池连接的最小公共接口
type execer interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

// conn 返回当前连接：有事务绑定用事务连接，否则用池连接。
// 返回包装类型，SQL 统一 `?` 占位符按驱动风格转换（调用点零改动）。
func (r *Repository) conn(ctx context.Context) phConn {
	if tx, ok := ctx.Value(txKey{}).(*sql.Tx); ok {
		return phConn{inner: tx, phStyle: r.phStyle}
	}
	return phConn{inner: r.db, phStyle: r.phStyle}
}

// phConn 包装连接：执行前转换占位符
type phConn struct {
	inner interface {
		execer
		queryer
	}
	phStyle string
}

func (c phConn) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return c.inner.ExecContext(ctx, ConvertPlaceholder(query, c.phStyle), args...)
}

func (c phConn) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return c.inner.QueryContext(ctx, ConvertPlaceholder(query, c.phStyle), args...)
}

func (c phConn) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	return c.inner.QueryRowContext(ctx, ConvertPlaceholder(query, c.phStyle), args...)
}

// ─── ProcessDefine ─────────────────────────────────────────────────────────────

func (r *Repository) FindDefineByID(ctx context.Context, id int64) (*model.ProcessDefine, error) {
	c := r.conn(ctx)
	row := c.QueryRowContext(ctx,
		"SELECT id, name, display_name, type, state, content, version, create_time, create_user, update_time, update_user FROM wf_process_define WHERE id = ?",
		id)
	def := &model.ProcessDefine{}
	var content []byte
	err := row.Scan(&def.ID, &def.Name, &def.DisplayName, &nullStrScan{&def.Type}, &def.State, &content, &def.Version,
		&nullTimeScan{&def.CreateTime}, &nullStrScan{&def.CreateUser},
		&nullTimeScan{&def.UpdateTime}, &nullStrScan{&def.UpdateUser})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	def.Content = content
	return def, nil
}

// FindDefineByName 按流程编码查最新一条定义（version desc,id desc，deploy 版本管理用）。
func (r *Repository) FindDefineByName(ctx context.Context, name string) (*model.ProcessDefine, error) {
	return r.FindDefineByNameAndVersion(ctx, name, nil)
}

// FindDefineByNameAndVersion 子流程定义定位（issues/257）；不附加 state 过滤。
func (r *Repository) FindDefineByNameAndVersion(ctx context.Context, name string, version *int) (*model.ProcessDefine, error) {
	c := r.conn(ctx)
	query := "SELECT id, name, display_name, type, state, content, version, create_time, create_user, update_time, update_user FROM wf_process_define WHERE name = ?"
	args := []interface{}{name}
	if version != nil {
		query += " AND version = ?"
		args = append(args, *version)
	}
	query += " ORDER BY version DESC, id DESC LIMIT 1"
	row := c.QueryRowContext(ctx, query, args...)
	def := &model.ProcessDefine{}
	var content []byte
	err := row.Scan(&def.ID, &def.Name, &def.DisplayName, &nullStrScan{&def.Type}, &def.State, &content, &def.Version,
		&nullTimeScan{&def.CreateTime}, &nullStrScan{&def.CreateUser},
		&nullTimeScan{&def.UpdateTime}, &nullStrScan{&def.UpdateUser})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	def.Content = content
	return def, nil
}

// 定义写操作（v1.0.1，集成反馈①）。SQL 与 jeeflow-java JdbcProcessRepository 对齐；
// State/Version 零值按 Java null 语义默认 1。

func (r *Repository) SaveDefine(ctx context.Context, def *model.ProcessDefine) error {
	if def.ID == 0 {
		def.ID = r.idGen.NextID()
	}
	if def.State == 0 {
		def.State = 1
	}
	if def.Version == 0 {
		def.Version = 1
	}
	c := r.conn(ctx)
	now := time.Now()
	if def.CreateTime.IsZero() {
		def.CreateTime = now
	}
	if def.UpdateTime.IsZero() {
		def.UpdateTime = now
	}
	if def.CreateUser == "" {
		def.CreateUser = def.UpdateUser
	}
	_, err := c.ExecContext(ctx,
		"INSERT INTO wf_process_define (id, name, display_name, type, state, content, version, create_time, create_user, update_time, update_user) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
		def.ID, def.Name, def.DisplayName, def.Type, def.State, def.Content, def.Version,
		def.CreateTime, def.CreateUser, def.UpdateTime, def.UpdateUser)
	return err
}

func (r *Repository) UpdateDefine(ctx context.Context, def *model.ProcessDefine) error {
	// audit8 R5：写透调用方值（不再把 state/version 的 0 兜底成 1）——0 是合法取值
	// （停用态 / 首个版本），redeploy 由门面先读再写回填；兜底会复活停用定义
	c := r.conn(ctx)
	_, err := c.ExecContext(ctx,
		"UPDATE wf_process_define SET name=?, display_name=?, type=?, state=?, content=?, version=?, update_time=?, update_user=? WHERE id=?",
		def.Name, def.DisplayName, def.Type, def.State, def.Content, def.Version,
		time.Now(), def.UpdateUser, def.ID)
	return err
}

func (r *Repository) UpdateDefineState(ctx context.Context, defineID int64, state int) error {
	c := r.conn(ctx)
	_, err := c.ExecContext(ctx,
		"UPDATE wf_process_define SET state=?, update_time=? WHERE id=?",
		state, time.Now(), defineID)
	return err
}

func (r *Repository) RemoveDefine(ctx context.Context, defineID int64) error {
	c := r.conn(ctx)
	_, err := c.ExecContext(ctx, "DELETE FROM wf_process_define WHERE id=?", defineID)
	return err
}

func (r *Repository) HasInstancesByDefineID(ctx context.Context, defineID int64) (bool, error) {
	c := r.conn(ctx)
	var count int
	if err := c.QueryRowContext(ctx,
		"SELECT COUNT(1) FROM wf_process_instance WHERE process_define_id=?", defineID).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// ─── ProcessInstance ───────────────────────────────────────────────────────────

const instanceCols = "id, parent_id, process_define_id, state, parent_node_name, business_no, operator, expire_time, variable, create_time, create_user, update_time, update_user"

func (r *Repository) FindInstanceByID(ctx context.Context, id int64) (*model.ProcessInstance, error) {
	c := r.conn(ctx)
	row := c.QueryRowContext(ctx,
		"SELECT "+instanceCols+" FROM wf_process_instance WHERE id = ?", id)
	inst := &model.ProcessInstance{}
	var parentID sql.NullInt64
	var variable []byte
	err := row.Scan(&inst.ID, &parentID, &inst.DefineID, &inst.State, &nullStrScan{&inst.ParentNodeName},
		&nullStrScan{&inst.BusinessNo}, &nullStrScan{&inst.Operator}, &nullTimePtrScan{&inst.ExpireTime}, &variable,
		&nullTimeScan{&inst.CreateTime}, &nullStrScan{&inst.CreateUser},
		&nullTimeScan{&inst.UpdateTime}, &nullStrScan{&inst.UpdateUser})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if parentID.Valid {
		v := parentID.Int64
		inst.ParentID = &v
	}
	if len(variable) > 0 {
		inst.Variables = decodeVariables(variable)
	}
	// issues/110：聚合水合——二次查 wf_process_task 装任务副本（含 ActorIDs），
	// 对齐 Java findTasksByInstanceId / PHP PdoProcessRepository / C# issues/89；
	// 否则门面 detail 的 tasks/activeTaskList 恒空。
	// 复用 FindHistoryTasks（ORDER BY id ASC + 批查 actor，同连接/事务内经 ctx 复用）
	tasks, err := r.FindHistoryTasks(ctx, id)
	if err != nil {
		return nil, err
	}
	inst.Tasks = tasks
	return inst, nil
}

func (r *Repository) SaveInstance(ctx context.Context, inst *model.ProcessInstance) error {
	c := r.conn(ctx)
	variable, _ := json.Marshal(inst.Variables)
	_, err := c.ExecContext(ctx,
		"INSERT INTO wf_process_instance (id, parent_id, process_define_id, state, parent_node_name, business_no, operator, expire_time, variable, create_time, create_user, update_time, update_user) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
		inst.ID, inst.ParentID, inst.DefineID, inst.State, inst.ParentNodeName, inst.BusinessNo,
		inst.Operator, inst.ExpireTime, variable, inst.CreateTime, inst.CreateUser, inst.UpdateTime, inst.UpdateUser)
	return err
}

func (r *Repository) UpdateInstance(ctx context.Context, inst *model.ProcessInstance) error {
	c := r.conn(ctx)
	variable, _ := json.Marshal(inst.Variables)
	_, err := c.ExecContext(ctx,
		"UPDATE wf_process_instance SET state=?, parent_node_name=?, business_no=?, operator=?, expire_time=?, variable=?, update_time=?, update_user=? WHERE id=?",
		inst.State, inst.ParentNodeName, inst.BusinessNo, inst.Operator, inst.ExpireTime, variable,
		inst.UpdateTime, inst.UpdateUser, inst.ID)
	if err != nil {
		return err
	}
	// v1.0.1：级联持久化聚合根内任务状态变更（同连接，规范 05「事务约定」节）
	for _, task := range inst.Tasks {
		if task.ID != 0 {
			if err := r.updateTaskWithConn(ctx, c, task); err != nil {
				return err
			}
		}
	}
	return nil
}

// ─── ProcessTask ───────────────────────────────────────────────────────────────

const taskCols = "id, process_instance_id, task_name, display_name, task_type, perform_type, task_state, operator, finish_time, expire_time, form_key, task_parent_id, variable, create_time, create_user, update_time, update_user"

// scanTask 从 row 扫描任务（含 Nullable 字段处理）
type scanner interface {
	Scan(dest ...interface{}) error
}

const maxExactJSONInteger = int64(1<<53 - 1)

func decodeVariables(raw []byte) map[string]interface{} {
	var vars map[string]interface{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&vars) != nil {
		return nil
	}
	return preserveLargeJSONNumbers(vars).(map[string]interface{})
}

func preserveLargeJSONNumbers(value interface{}) interface{} {
	switch v := value.(type) {
	case map[string]interface{}:
		for key, item := range v {
			v[key] = preserveLargeJSONNumbers(item)
		}
		return v
	case []interface{}:
		for i, item := range v {
			v[i] = preserveLargeJSONNumbers(item)
		}
		return v
	case json.Number:
		if n, err := v.Int64(); err == nil {
			if n > maxExactJSONInteger || n < -maxExactJSONInteger {
				return n
			}
			return float64(n)
		}
		if n, err := v.Float64(); err == nil {
			return n
		}
		return v.String()
	default:
		return value
	}
}

func scanTask(row scanner) (*model.ProcessTask, error) {
	t := &model.ProcessTask{}
	var parentTaskID sql.NullInt64
	var variable []byte
	err := row.Scan(&t.ID, &t.ProcessInstanceID, &t.TaskName, &t.DisplayName, &t.TaskType,
		&t.PerformType, &t.TaskState, &nullStrScan{&t.ActorID}, &nullTimePtrScan{&t.FinishTime},
		&nullTimePtrScan{&t.ExpireTime}, &nullStrScan{&t.FormKey}, &parentTaskID,
		&variable, &nullTimeScan{&t.CreateTime}, &nullStrScan{&t.CreateUser},
		&nullTimeScan{&t.UpdateTime}, &nullStrScan{&t.UpdateUser})
	if err != nil {
		return nil, err
	}
	if parentTaskID.Valid {
		v := parentTaskID.Int64
		t.ParentTaskID = &v
	}
	if len(variable) > 0 {
		t.Variables = decodeVariables(variable)
	}
	return t, nil
}

func (r *Repository) FindTaskByID(ctx context.Context, taskID int64) (*model.ProcessTask, error) {
	c := r.conn(ctx)
	row := c.QueryRowContext(ctx, "SELECT "+taskCols+" FROM wf_process_task WHERE id = ?", taskID)
	t, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	actors, err := r.findTaskActors(ctx, taskID)
	if err != nil {
		return nil, err
	}
	t.ActorIDs = actors
	return t, nil
}

func (r *Repository) SaveTask(ctx context.Context, task *model.ProcessTask) error {
	c := r.conn(ctx)
	variable, _ := json.Marshal(task.Variables)
	_, err := c.ExecContext(ctx,
		"INSERT INTO wf_process_task (id, process_instance_id, task_name, display_name, task_type, perform_type, task_state, operator, finish_time, expire_time, form_key, task_parent_id, variable, create_time, create_user, update_time, update_user) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		task.ID, task.ProcessInstanceID, task.TaskName, task.DisplayName, task.TaskType, task.PerformType,
		task.TaskState, task.ActorID, task.FinishTime, task.ExpireTime, task.FormKey, task.ParentTaskID,
		variable, task.CreateTime, task.CreateUser, task.UpdateTime, task.UpdateUser)
	if err != nil {
		return err
	}
	return r.replaceTaskActors(ctx, task.ID, task.ActorIDs)
}

func (r *Repository) UpdateTask(ctx context.Context, task *model.ProcessTask) error {
	return r.updateTaskWithConn(ctx, r.conn(ctx), task)
}

// updateTaskWithConn 用指定连接更新任务（实例级联时与实例更新同连接）
func (r *Repository) updateTaskWithConn(ctx context.Context, c phConn, task *model.ProcessTask) error {
	variable, _ := json.Marshal(task.Variables)
	_, err := c.ExecContext(ctx,
		"UPDATE wf_process_task SET task_state=?, operator=?, finish_time=?, expire_time=?, variable=?, update_time=?, update_user=? WHERE id=?",
		task.TaskState, task.ActorID, task.FinishTime, task.ExpireTime, variable, task.UpdateTime, task.UpdateUser, task.ID)
	return err
}

func (r *Repository) findTasksByState(ctx context.Context, instanceID int64, state model.TaskState, taskNames []string) ([]*model.ProcessTask, error) {
	c := r.conn(ctx)
	sqlStr := "SELECT " + taskCols + " FROM wf_process_task WHERE process_instance_id = ?"
	args := []interface{}{instanceID}
	if state >= 0 {
		sqlStr += " AND task_state = ?"
		args = append(args, state)
	}
	if len(taskNames) > 0 {
		sqlStr += " AND task_name IN (?" + repeatPlaceholder(len(taskNames)-1) + ")"
		for _, n := range taskNames {
			args = append(args, n)
		}
	}
	sqlStr += " ORDER BY id ASC"
	rows, err := c.QueryContext(ctx, sqlStr, args...)
	if err != nil {
		return nil, err
	}
	var tasks []*model.ProcessTask
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		tasks = append(tasks, t)
	}
	rowErr := rows.Err()
	// audit8 R9 145-3：**先关结果集、再逐任务补参与者**——旧形状在 rows 未关时嵌套发
	// FindTaskActors 查询，每条语句各走池连接时看不出来；事务内一次动作只有一条连接后，
	// 同连接上带未完结果集再发新语句直接撞 mysql "busy buffer"（驱动判坏连接 ⇒ 整个动作红）。
	rows.Close()
	if rowErr != nil {
		return nil, rowErr
	}
	for _, t := range tasks {
		actors, _ := r.findTaskActors(ctx, t.ID)
		t.ActorIDs = actors
	}
	return tasks, nil
}

func repeatPlaceholder(n int) string {
	s := ""
	for i := 0; i < n; i++ {
		s += ", ?"
	}
	return s
}

func (r *Repository) FindDoingTasks(ctx context.Context, instanceID int64, taskNames []string) ([]*model.ProcessTask, error) {
	return r.findTasksByState(ctx, instanceID, model.TaskStateDoing, taskNames)
}

func (r *Repository) FindDoneTasks(ctx context.Context, instanceID int64, taskNames []string) ([]*model.ProcessTask, error) {
	return r.findTasksByState(ctx, instanceID, model.TaskStateDone, taskNames)
}

func (r *Repository) FindHistoryTasks(ctx context.Context, instanceID int64) ([]*model.ProcessTask, error) {
	return r.findTasksByState(ctx, instanceID, -1, nil)
}

// ─── TaskActor ─────────────────────────────────────────────────────────────────

func (r *Repository) findTaskActors(ctx context.Context, taskID int64) ([]string, error) {
	c := r.conn(ctx)
	rows, err := c.QueryContext(ctx,
		"SELECT actor_id FROM wf_process_task_actor WHERE process_task_id = ? ORDER BY id ASC", taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actors []string
	for rows.Next() {
		// issues/141 G3：actor_id 本栈 DDL 为 NOT NULL，NULL 只可能来自混库时其他栈（宽松 DDL）写入的脏行。
		// []string 无法承载 nil，投成 "" 会把"空归属"伪造成一个真实参与者（污染 actor 判定）。
		// ⇒ 显式跳过 NULL 行：非脏行读回语义不变，脏行不入列。
		var a sql.NullString
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		if !a.Valid {
			continue
		}
		actors = append(actors, a.String)
	}
	return actors, rows.Err()
}

func (r *Repository) FindTaskActors(ctx context.Context, taskID int64) ([]string, error) {
	return r.findTaskActors(ctx, taskID)
}

func (r *Repository) replaceTaskActors(ctx context.Context, taskID int64, actors []string) error {
	c := r.conn(ctx)
	if _, err := c.ExecContext(ctx, "DELETE FROM wf_process_task_actor WHERE process_task_id = ?", taskID); err != nil {
		return err
	}
	return r.insertTaskActors(ctx, c, taskID, actors)
}

// insertTaskActors 批量插入参与者关系（关系表主键非自增，需显式生成）
func (r *Repository) insertTaskActors(ctx context.Context, c interface {
	execer
}, taskID int64, actors []string) error {
	now := time.Now()
	for _, a := range actors {
		if _, err := c.ExecContext(ctx,
			"INSERT INTO wf_process_task_actor (id, process_task_id, actor_id, create_time, create_user) VALUES (?,?,?,?,?)",
			r.idGen.NextID(), taskID, a, now, "jeeflow"); err != nil {
			return err
		}
	}
	return nil
}

// AddTaskActor 追加任务参与者（SQL 仓，追加语义不清空原参与者，issues/03）。
//
// issues/142 B 批（spec 06-facade.md §2.11「归属值写侧归一」·写侧兜底层）：入参先过
// [spi.NormalizeActors]——空串/纯空白丢弃、actor_id 一律写 trim 后的串、同一次调用内折叠；
// 与内存仓同判据、两仓必须同答案（issues/117 场景 27 那把尺子）。判据要落在这一层而不只在
// 门面/引擎的入参解析里：绕过门面直连仓储的调用方照样能把空归属值灌进
// wf_process_task_actor.actor_id（issues/129 那族"空 operator 读全库"的上游进水口）；
// 不 trim 还会让" 123 "与"123"落两行，把既有判重打穿。
//
// ⚠️ 反向哨兵：只吃空值，"0" 这类"看起来像空"的正常 id 不得被丢掉（"0" 与 "00" 是两个人）。
// ⚠️ 主键 taskID 不套用本判据——§2.11「主键类参数另判一档」，缺失/0 由调用方响亮报错。
func (r *Repository) AddTaskActor(ctx context.Context, taskID int64, actors []string) error {
	actors = spi.NormalizeActors(actors...) // 写侧兜底：trim＋丢空＋同次折叠（判据单点）
	if len(actors) == 0 {
		return nil
	}
	// 追加语义（对齐 boot2/boot3，issues/03）：查已有参与者，去重后仅插入新增，不清空原参与者
	existing, err := r.findTaskActors(ctx, taskID)
	if err != nil {
		return err
	}
	// 比较一律取 trim 后的值（硬要求②）：历史脏行（修复前落下的未 trim 原值）与归一后的入参
	// 判为同一个人 ⇒ 不再落第二行。库里行上的原值不清理（同 issues/141 G2 的读侧立场）。
	seen := make(map[string]bool)
	for _, a := range spi.NormalizeActors(existing...) {
		seen[a] = true
	}
	var toAdd []string
	for _, a := range actors {
		if !seen[a] {
			seen[a] = true
			toAdd = append(toAdd, a)
		}
	}
	if len(toAdd) == 0 {
		return nil
	}
	return r.insertTaskActors(ctx, r.conn(ctx), taskID, toAdd)
}

// RemoveTaskActor 移除任务参与者（SQL 仓，**删除腿**）。
//
// issues/137 §3-6（spec 06-facade.md §processTask/removeTaskActor 语义 6 ＋ §2.11 写点表末行，
// owner 2026-10-02 拍「两形并集」）：删除值先过 [spi.ActorDeleteForms] 一枚单点，`IN` 的占位符
// 数量按展开后的并集长度算——
// ① 空值（nil/空串/纯空白）一律不喂 DELETE，否则历史 actor_id 空串 脏行会被批量误删
// （那是替脏数据做掉唯一痕迹，issues/129 那族"空归属值读全库"的删除位对偶）；
// ② 非空值同时以「原值」与「trim 值」两形进 IN：只取 trim 形 ⇒ 门面按语义 6 交出的脏行原值
// " 9101 " 被削成 9101，真库（MySQL 8.0 NO PAD 系排序规则连尾部空格都算进比较、5.7 PAD SPACE 系
// 只忽略尾部，前导空格在两系下都算）那一行删不掉而门面报成功（**假成功**：被摘的人待办还在）；
// 只取原值（本仓改前就是这一派：裸传 actors）⇒ 绕过门面直连仓储的调用方传 " 8601 " 删不掉
// 写侧归一后落库的规范行（issues/142 §9.2 那一路）；
// ③ 展开后为空 ⇒ 早退，**一条 DELETE 都不发**（不得退化成"清空该任务全部参与者"）。
//
// ⚠️ 与上面 [Repository.AddTaskActor] 的**写侧义务不同**（写侧只落 trim 形），别照抄。
// ⚠️ 反向哨兵：判空只吃"trim 后为空"，"0" 是合法 id，且 "0" 与 "00" 是两个人。
// ⚠️ 主键 taskID 不套用本判据（§2.11「主键类参数另判一档」）。与内存仓同一条判据、
// 两仓必须同答案（issues/117 场景 27 那把尺子）。
func (r *Repository) RemoveTaskActor(ctx context.Context, taskID int64, actors []string) error {
	forms := spi.ActorDeleteForms(actors...) // 删除腿单点：丢空＋「原值 ∪ trim 值」两形并集
	if len(forms) == 0 {
		return nil // ③ 早退：一条 DELETE 都不发
	}
	c := r.conn(ctx)
	sqlStr := "DELETE FROM wf_process_task_actor WHERE process_task_id = ? AND actor_id IN (?" + repeatPlaceholder(len(forms)-1) + ")"
	args := []interface{}{taskID}
	for _, a := range forms {
		args = append(args, a)
	}
	_, err := c.ExecContext(ctx, sqlStr, args...)
	return err
}

// ─── CcInstance（抄送）─────────────────────────────────────────────────────────

// CreateCcInstance 建 cc 行（逐抄送人一条 INSERT）。
//
// issues/141 G2 写侧判重＝幂等空操作（spec 06 §4）：同一 (实例, 被抄送人) 已有 cc 行时
// **跳过**——①不新增行 ②不重置未读（state 保持原值）③不更新原行时间（不走 UPDATE，
// create_time/update_time 与原行 id 逐字不变）。判重放在写侧而不是查询侧：查询保持现状
// 不引入 DISTINCT，历史重复行也不清理。同一次调用内的重复也算"已存在"，只落一行。
// 读侧与内存仓同一条判据（[Repository.FindCcActorIDs]），两仓必须同答案。
//
// issues/141 G10「空抄送人不建 cc 行」（spec 06 §2.10）**写侧兜底层**：入参先过
// [spi.NormalizeActors]——空串/纯空白丢弃、actor_id 一律写 trim 后的串。判据要落在这一层
// 而不只在引擎漏斗里：绕过引擎/门面直连仓储的调用方同样建不出 actor_id 为空串 的行（空归属值正是
// issues/129 那族"空 operator 读全库"的病根）；" 123 " 与 "123" 判为同一人，才与上面的
// 写侧判重是同一条尺子。与内存仓同判据、两仓必须同答案（issues/117 场景 27）。
func (r *Repository) CreateCcInstance(ctx context.Context, instanceID int64, creator string, actorIDs ...string) error {
	existing, err := r.FindCcActorIDs(ctx, instanceID)
	if err != nil {
		return err
	}
	c := r.conn(ctx)
	now := time.Now()
	for _, actorID := range spi.NormalizeActors(actorIDs...) {
		if containsStr(existing, actorID) {
			continue // 已有行：①不新增 ②不重置 state ③不刷时间
		}
		if _, err := c.ExecContext(ctx,
			"INSERT INTO wf_process_cc_instance (id, process_instance_id, actor_id, state, create_time, create_user, update_time, update_user) VALUES (?,?,?,0,?,?,?,?)",
			r.idGen.NextID(), instanceID, actorID, now, creator, now, creator); err != nil {
			return err
		}
		existing = append(existing, actorID) // 同一次调用内的重复也按"已存在"处理
	}
	return nil
}

// FindCcActorIDs 某实例已有的 cc 行 actor id（issues/141 G2 写侧判重的读侧，对齐 Java
// IProcessRepository.findCcActorIds）。取真实行集、按建行顺序（ORDER BY id，与内存仓一致，
// 也让"实际新建子集"的逐人 fire 顺序稳定可断言）。走 r.conn(ctx)，WithTx 时与插入同事务。
func (r *Repository) FindCcActorIDs(ctx context.Context, instanceID int64) ([]string, error) {
	rows, err := r.conn(ctx).QueryContext(ctx,
		"SELECT actor_id FROM wf_process_cc_instance WHERE process_instance_id = ? ORDER BY id", instanceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var actorIDs []string
	for rows.Next() {
		var actorID string
		if err := rows.Scan(&actorID); err != nil {
			return nil, err
		}
		actorIDs = append(actorIDs, actorID)
	}
	return actorIDs, rows.Err()
}

// CreateCcInstanceIfAbsent 写侧幂等建 cc 行，返回**实际新建**的 actor 子集（issues/141 G2，
// 对齐 Java IProcessRepository.createCcInstanceIfAbsent）。子集为空 ⇒ 没有发生"创建" ⇒
// 调用方整支不得 fire CC_CREATE（spec 11.2 原则 1「码=事实」）。
//
// issues/141 G10：子集直接拿去逐人 fire 码 4 ⇒ **不得含空值、也不得含未 trim 的值**，
// 判据与 [Repository.CreateCcInstance] 同一支（[spi.NormalizeActors]）。
func (r *Repository) CreateCcInstanceIfAbsent(ctx context.Context, instanceID int64, creator string, actorIDs ...string) ([]string, error) {
	existing, err := r.FindCcActorIDs(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	var fresh []string
	for _, actorID := range spi.NormalizeActors(actorIDs...) {
		if containsStr(existing, actorID) || containsStr(fresh, actorID) {
			continue
		}
		fresh = append(fresh, actorID)
	}
	if len(fresh) == 0 {
		return nil, nil
	}
	if err := r.CreateCcInstance(ctx, instanceID, creator, fresh...); err != nil {
		return nil, err
	}
	return fresh, nil
}

func (r *Repository) UpdateCcStatus(ctx context.Context, instanceID int64, actorID string) error {
	// issues/142 B 批（spec 06-facade.md §2.11「updateCCStatus 的 operator」那一行）：入参归一后
	// 再比，归属为空 ⇒ 一条不动（严禁退化成"这条条件不加"把 state=1 打到历史 actor_id 为空串 的脏行上）。
	// 与内存仓同一枚判据、同答案（[spi.NormalizeActors]）。
	target := spi.NormalizeActors(actorID)
	if len(target) == 0 {
		return nil
	}
	c := r.conn(ctx)
	_, err := c.ExecContext(ctx,
		"UPDATE wf_process_cc_instance SET state=1, update_time=? WHERE process_instance_id=? AND actor_id=?",
		time.Now(), instanceID, target[0])
	return err
}

// PageCcInstances 我的抄送分页（v1.3.0）：cc 表 join 实例 + 定义，按抄送人过滤（对齐 Java pageCcInstances）。
//
// **归属条件必填**（issues/141 G1 · spec 06 §2.5）：见 [spi.ProcessRepository.PageCcInstances]——
// 归属没给**有效**值（显式入参空 / cc.actor_id 条件是空值形态）⇒ 空页（total=0、rows 空集），
// 判据与本栈内存仓逐字同一条，两仓必须同答案。
func (r *Repository) PageCcInstances(ctx context.Context, query spi.PageQuery, actorID string) ([]*model.CcInstanceRow, int, error) {
	// issues/129 案 A 第二层 ＋ issues/141 G1：cc.actor_id 是归属列，归属入参为空或条件为
	// 空值形态 ⇒ 空页（判据同 PageInstances，且不折叠成"这条不加"）。
	if !ccOwnershipEffective(query, actorID) {
		return []*model.CcInstanceRow{}, 0, nil
	}
	pageNum, pageSize := query.PageNum, query.PageSize
	if pageNum <= 0 {
		pageNum = 1
	}
	if pageSize <= 0 {
		pageSize = 10
	}
	condSQL, condArgs := buildWhere(query.Conditions, ccWhitelist)
	where := " FROM wf_process_instance t" +
		" LEFT JOIN wf_process_define pd ON t.process_define_id = pd.id" +
		" LEFT JOIN wf_process_cc_instance cc ON t.id = cc.process_instance_id" +
		" WHERE cc.actor_id = ?" + condSQL
	ccArgs := append([]interface{}{actorID}, condArgs...)

	var total int
	if err := r.conn(ctx).QueryRowContext(ctx, "SELECT COUNT(*) "+where, ccArgs...).Scan(&total); err != nil {
		return nil, 0, err
	}

	cols := "t.id, t.parent_id, t.process_define_id, t.state, t.parent_node_name, t.business_no," +
		" t.operator, t.expire_time, t.variable, t.create_time, t.create_user, t.update_time, t.update_user," +
		" pd.name, pd.display_name, pd.version"
	ccArgs = append(ccArgs, pageSize, (pageNum-1)*pageSize)
	sqlStr := "SELECT " + cols + where + " ORDER BY t.id ASC LIMIT ? OFFSET ?"
	rows, err := r.conn(ctx).QueryContext(ctx, sqlStr, ccArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var result []*model.CcInstanceRow
	for rows.Next() {
		row := &model.CcInstanceRow{}
		var parentID sql.NullInt64
		var variable []byte
		var defineVersion sql.NullInt64
		var businessNo, operator, defineName, defineDisplayName sql.NullString
		if err := rows.Scan(&row.ID, &parentID, &row.DefineID, &row.State, &nullStrScan{&row.ParentNodeName},
			&businessNo, &operator, &nullTimePtrScan{&row.ExpireTime}, &variable,
			&nullTimeScan{&row.CreateTime}, &nullStrScan{&row.CreateUser},
			&nullTimeScan{&row.UpdateTime}, &nullStrScan{&row.UpdateUser},
			&defineName, &defineDisplayName, &defineVersion); err != nil {
			return nil, 0, err
		}
		row.BusinessNo = nullStrToPtr(businessNo)
		row.Operator = nullStrToPtr(operator)
		row.DefineName = nullStrToPtr(defineName)
		row.DefineDisplayName = nullStrToPtr(defineDisplayName)
		if parentID.Valid {
			v := parentID.Int64
			row.ParentID = &v
		}
		if len(variable) > 0 {
			row.Variables = decodeVariables(variable)
		}
		if defineVersion.Valid {
			row.DefineVersion = int(defineVersion.Int64)
		}
		result = append(result, row)
	}
	return result, total, rows.Err()
}

// 编译期断言：实现 spi.ProcessRepository
var _ spi.ProcessRepository = (*Repository)(nil)

// ─── 核心表分页（v1.5.0，对齐 Java pageDefines/pageInstances/pageTodoTasks/pageDoneTasks）──

// PageDefines 流程定义分页
func (r *Repository) PageDefines(ctx context.Context, query spi.PageQuery) ([]*model.DefineRow, int, error) {
	pageNum, pageSize := normPage(query)
	condSQL, condArgs := buildWhere(query.Conditions, defineWhitelist)
	where := " FROM wf_process_define t WHERE 1=1" + condSQL
	var total int
	if err := r.conn(ctx).QueryRowContext(ctx, "SELECT COUNT(*) "+where, condArgs...).Scan(&total); err != nil {
		return nil, 0, err
	}
	args := append(append([]interface{}{}, condArgs...), pageSize, (pageNum-1)*pageSize)
	rows, err := r.conn(ctx).QueryContext(ctx,
		"SELECT id, name, display_name, type, state, version, create_time, create_user, update_time, update_user"+
			where+" ORDER BY t.id DESC LIMIT ? OFFSET ?",
		args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var result []*model.DefineRow
	for rows.Next() {
		row := &model.DefineRow{}
		var defineType sql.NullString
		if err := rows.Scan(&row.ID, &row.Name, &row.DisplayName, &defineType, &row.State, &row.Version,
			&nullTimeScan{&row.CreateTime}, &nullStrScan{&row.CreateUser},
			&nullTimeScan{&row.UpdateTime}, &nullStrScan{&row.UpdateUser}); err != nil {
			return nil, 0, err
		}
		row.Type = nullStrToPtr(defineType)
		result = append(result, row)
	}
	return result, total, rows.Err()
}

// PageInstances 我发起的流程实例分页（operator 过滤，join 定义）
func (r *Repository) PageInstances(ctx context.Context, query spi.PageQuery, operator string) ([]*model.InstanceRow, int, error) {
	// issues/129 案 A 第二层：归属入参空 ⇒ 空页。本栈 SQL 侧的归属谓词是**绑定参数**
	// （WHERE t.operator = ?），不会像 Java 那样被"空值不加条件"整条丢掉 ⇒ 无"读全库"形态，
	// 但空串会被当成真实值去比对（库里存在 operator='' 的脏行时照样误出）；spec 06 §2.5
	// 的判据是"归属列为空 ⇒ 空页"，故显式早返回，与 m_ 条件侧的 AND 1=0 同判据。
	if blankOwnership(operator) {
		return nil, 0, nil
	}
	pageNum, pageSize := normPage(query)
	condSQL, condArgs := buildWhere(query.Conditions, instanceWhitelist)
	where := " FROM wf_process_instance t LEFT JOIN wf_process_define pd ON t.process_define_id = pd.id WHERE t.operator = ?" + condSQL
	var total int
	if err := r.conn(ctx).QueryRowContext(ctx, "SELECT COUNT(*) "+where, append([]interface{}{operator}, condArgs...)...).Scan(&total); err != nil {
		return nil, 0, err
	}
	cols := "t.id, t.parent_id, t.process_define_id, t.state, t.parent_node_name, t.business_no," +
		" t.operator, t.expire_time, t.variable, t.create_time, t.create_user, t.update_time, t.update_user," +
		" pd.name, pd.display_name, pd.version"
	args := append([]interface{}{operator}, condArgs...)
	args = append(args, pageSize, (pageNum-1)*pageSize)
	rows, err := r.conn(ctx).QueryContext(ctx,
		"SELECT "+cols+where+" ORDER BY t.id DESC LIMIT ? OFFSET ?", args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var result []*model.InstanceRow
	for rows.Next() {
		row := &model.InstanceRow{}
		var parentID sql.NullInt64
		var variable []byte
		var defVersion sql.NullInt64
		var businessNo, operator, defineName, defineDisplayName sql.NullString
		if err := rows.Scan(&row.ID, &parentID, &row.DefineID, &row.State, &nullStrScan{&row.ParentNodeName},
			&businessNo, &operator, &nullTimePtrScan{&row.ExpireTime}, &variable,
			&nullTimeScan{&row.CreateTime}, &nullStrScan{&row.CreateUser},
			&nullTimeScan{&row.UpdateTime}, &nullStrScan{&row.UpdateUser},
			&defineName, &defineDisplayName, &defVersion); err != nil {
			return nil, 0, err
		}
		row.BusinessNo = nullStrToPtr(businessNo)
		row.Operator = nullStrToPtr(operator)
		row.DefineName = nullStrToPtr(defineName)
		row.DefineDisplayName = nullStrToPtr(defineDisplayName)
		if parentID.Valid {
			v := parentID.Int64
			row.ParentID = &v
		}
		if len(variable) > 0 {
			row.Variables = decodeVariables(variable)
		}
		if defVersion.Valid {
			row.DefineVersion = int(defVersion.Int64)
		}
		result = append(result, row)
	}
	return result, total, rows.Err()
}

// PageTodoTasks 我的待办分页（actorID 过滤，仅进行中任务）
func (r *Repository) PageTodoTasks(ctx context.Context, query spi.PageQuery, actorID string) ([]*model.TaskRow, int, error) {
	return r.pageTasks(ctx, query, false, actorID)
}

// PageDoneTasks 我的已办分页（operator 过滤，非进行中任务）
func (r *Repository) PageDoneTasks(ctx context.Context, query spi.PageQuery, operator string) ([]*model.TaskRow, int, error) {
	return r.pageTasks(ctx, query, true, operator)
}

// pageTasks 待办/已办分页（对齐 Java pageTasks：todo 按 actor 过滤、done 按操作人过滤）
func (r *Repository) pageTasks(ctx context.Context, query spi.PageQuery, done bool, filter string) ([]*model.TaskRow, int, error) {
	// issues/129 案 A 第二层：todo 的 pta.actor_id / done 的 t.operator 都是归属列，
	// 归属入参为空 ⇒ 空页（判据同 PageInstances，绝不折叠成"不过滤"读全库）。
	if blankOwnership(filter) {
		return nil, 0, nil
	}
	pageNum, pageSize := normPage(query)
	condSQL, condArgs := buildWhere(query.Conditions, taskWhitelist)
	where := " FROM wf_process_task t" +
		" LEFT JOIN wf_process_instance pi ON t.process_instance_id = pi.id" +
		" LEFT JOIN wf_process_define pd ON pi.process_define_id = pd.id" +
		" LEFT JOIN wf_process_task_actor pta ON t.id = pta.process_task_id" +
		" WHERE 1=1" + filterWhere(done, filter) + condSQL
	args := append([]interface{}{filter}, condArgs...)
	var total int
	if err := r.conn(ctx).QueryRowContext(ctx, "SELECT COUNT(DISTINCT t.id) "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	cols := "DISTINCT t.id, t.process_instance_id, t.task_name, t.display_name, t.task_type, t.perform_type," +
		" t.task_state, t.operator, t.finish_time, t.expire_time, t.form_key, t.task_parent_id, t.variable," +
		" t.create_time, t.create_user, t.update_time, t.update_user," +
		" pd.name, pd.display_name, pd.version, pi.variable, pi.create_time, pi.state"
	sqlStr := "SELECT " + cols + where + " ORDER BY t.id DESC LIMIT ? OFFSET ?"
	args = append(args, pageSize, (pageNum-1)*pageSize)
	rows, err := r.conn(ctx).QueryContext(ctx, sqlStr, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var result []*model.TaskRow
	for rows.Next() {
		row := &model.TaskRow{}
		var parentTaskID sql.NullInt64
		var variable, instVariable []byte
		var taskOperator, taskFormKey, defineName, defineDisplayName sql.NullString
		// issues/141 G7：可空**数值**列同 G3 的病，只是列族不同——task_type / perform_type / task_state
		// 建表即 NULL 允许（schema-mysql.sql:43-45），pd.version 走 LEFT JOIN（定义行缺失即 NULL，
		// 孤儿任务真实存在：RemoveDefine 只删定义行、任务行留着），且 define.version 列本身也可空
		// （schema-mysql.sql:10）。裸扫进 int 会让 database/sql 报
		// `converting NULL to int(64) is unsupported`（MySQL 驱动回 int64、sqlite 回 int，同一病灶）
		// ⇒ **整条待办/已办分页失败**（不是单列降级）。
		// 出口形状遵 jeeflow-java JdbcProcessRepository.mapTaskRow:1122-1124 的 rs.getInt：
		// SQL NULL ⇒ Java int 0（wasNull 只用来判空，不改变出口值），故用 sql.NullInt64 接收后取
		// Int64（!Valid 时天然为 0）。**不改**成 *int64：G3 刚定下的指针投影只针对 string 家族，
		// 扩大形状会把分页 DTO / 前端契约一起牵进来。
		// 备注：task_state 这一列在两条分页谓词（`= 10` / `<> 10`，见 filterWhere）下 NULL 行根本
		// 进不了结果集，收它属防御性同口径（谓词一改就是同一个雷），不为它单独造夹具。
		var taskType, performType, taskState, defineVersion sql.NullInt64
		// issues/250：实例态走同一套 NullInt64 接收（LEFT JOIN 未命中即 NULL），再折成 *int 投 null。
		var instState sql.NullInt64
		if err := rows.Scan(&row.ID, &row.ProcessInstanceID, &row.TaskName, &row.DisplayName,
			&taskType, &performType, &taskState, &taskOperator,
			&nullTimePtrScan{&row.FinishTime}, &nullTimePtrScan{&row.ExpireTime},
			&taskFormKey, &parentTaskID, &variable,
			&nullTimeScan{&row.CreateTime}, &nullStrScan{&row.CreateUser},
			&nullTimeScan{&row.UpdateTime}, &nullStrScan{&row.UpdateUser},
			&defineName, &defineDisplayName,
			&defineVersion, &instVariable, &nullTimeScan{&row.InstanceCreateTime},
			&instState); err != nil {
			return nil, 0, err
		}
		row.TaskType = int(taskType.Int64)
		row.PerformType = int(performType.Int64)
		row.TaskState = model.TaskState(taskState.Int64)
		row.DefineVersion = int(defineVersion.Int64)
		// issues/250：实例不在场 ⇒ 不造 0，保持 nil 投 JSON null（0 不是合法状态，
		// 前端「有值且非 10 才置灰」的判据会被 0 误导）。
		if instState.Valid {
			instStateVal := int(instState.Int64)
			row.InstanceState = &instStateVal
		}
		row.Operator = nullStrToPtr(taskOperator)
		row.FormKey = nullStrToPtr(taskFormKey)
		row.ProcessDefineName = nullStrToPtr(defineName)
		row.ProcessDefineDisplayName = nullStrToPtr(defineDisplayName)
		if parentTaskID.Valid {
			v := parentTaskID.Int64
			row.TaskParentID = &v
		}
		if len(variable) > 0 {
			row.Variables = decodeVariables(variable)
		}
		if len(instVariable) > 0 {
			row.InstanceVariable = string(instVariable)
		}
		result = append(result, row)
	}
	return result, total, rows.Err()
}

// filterWhere 待办（task_state=10 + pta.actor_id 过滤）/ 已办（非进行中 + t.operator 过滤）
// ═══ 列白名单 + m_ 条件 WHERE 构建（issues/05-5，对齐 Java buildWhere） ═══

var taskWhitelist = map[string]bool{
	"t.id": true, "t.task_name": true, "t.display_name": true, "t.task_type": true,
	"t.perform_type": true, "t.task_state": true, "t.operator": true, "t.form_key": true,
	"t.create_time": true, "t.finish_time": true, "t.expire_time": true,
	"t.process_instance_id": true, "t.task_parent_id": true, "t.variable": true,
	"pi.id": true, "pi.business_no": true, "pi.operator": true, "pi.create_time": true, "pi.state": true,
	"pd.name": true, "pd.display_name": true, "pd.type": true,
	"pta.actor_id": true, "pta.process_task_id": true,
}

var instanceWhitelist = map[string]bool{
	"t.id": true, "t.parent_id": true, "t.process_define_id": true, "t.state": true,
	"t.business_no": true, "t.operator": true, "t.create_time": true, "t.expire_time": true,
	"t.variable": true, "pd.name": true, "pd.display_name": true, "pd.type": true, "pd.version": true,
}

var ccWhitelist = map[string]bool{
	"t.id": true, "t.process_define_id": true, "t.state": true, "t.business_no": true,
	"t.operator": true, "t.create_time": true, "t.variable": true,
	"pd.name": true, "pd.display_name": true, "pd.type": true, "pd.version": true,
	"cc.actor_id": true, "cc.state": true,
}

var defineWhitelist = map[string]bool{
	"t.id": true, "t.name": true, "t.display_name": true, "t.type": true, "t.state": true,
	"t.version": true, "t.create_time": true, "t.update_time": true,
}

// ownershipColumns 归属谓词列（issues/129）：这几列定义"这条记录属于谁"，空值绝不能等于"不过滤"。
// 逐字对齐 Java JdbcProcessRepository.OWNERSHIP_COLUMNS 与本栈白名单里的实际列名：
// todoList 用 pta.actor_id、doneList/instancePage 用 t.operator、ccList 用 cc.actor_id、
// 任务分页带出的实例发起人用 pi.operator。
var ownershipColumns = map[string]bool{
	"t.operator": true, "pi.operator": true, "pta.actor_id": true, "cc.actor_id": true,
}

// blankCondValue 条件值判空（对齐 Java 的 blankVal：null 或全空白串）。
func blankCondValue(val interface{}) bool {
	if val == nil {
		return true
	}
	if s, ok := val.(string); ok {
		return strings.TrimSpace(s) == ""
	}
	return false
}

// blankOwnership 归属入参判空（issues/129 案 A 第二层）：空串与全空白同判"空"⇒ 空页。
func blankOwnership(s string) bool { return strings.TrimSpace(s) == "" }

// ccOwnershipColumn 抄送分页的归属列名（内存仓同名同判据）。
const ccOwnershipColumn = "cc.actor_id"

// containsStr 列表包含判断（写侧判重用；与内存仓同名同语义）。
func containsStr(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

// conditionValueEffective 条件值是否"有效"（issues/141 G1，判据同 Java hasEffectiveCondition）：
// 值非 nil、字符串 TrimSpace 后非空、集合非空。等于 [blankCondValue] 加一档集合判据
// （空 IN 就是"没有人"，绝不能当成"这条条件不加"）。
func conditionValueEffective(val interface{}) bool {
	if val == nil {
		return false
	}
	switch t := val.(type) {
	case string:
		return strings.TrimSpace(t) != ""
	case []interface{}:
		return len(t) > 0
	case []string:
		return len(t) > 0
	}
	return true
}

// ccOwnershipEffective 抄送分页"归属条件必填"判据（issues/141 G1 · spec 06 §2.5，
// 内存仓同名同判据）：
//   - 显式 actorID 入参（本栈归属主通道，门面 ccList 恒挂 operator）必须是有效值；
//   - query.Conditions 里的 cc.actor_id 条件不得是空值形态（空串/全空白/nil/空集合）。
//
// 任一不满足 ⇒ 按"没给归属"处理 ⇒ 空页，绝不折叠成"这条不加"而返回全部实例
// （旧形状：LEFT JOIN wf_process_cc_instance 不带条件时放出**全部**实例，php PDO 仓的同款
// 反面教材，而本栈内存仓只放"有 cc 行的实例"——同一栈两个仓储两个答案，issues/117 场景 27
// 立过法）。空值三形里的 EQ 空串档另有 buildWhere 的 ownershipColumns `AND 1=0` 兜（issues/129），
// 本格多收的是"条件整条没给"与"空集合 IN"两档。
// 只收归属列：非归属列（m_LIKE_* 等可选过滤）的空值放行维持原样。
func ccOwnershipEffective(query spi.PageQuery, actorID string) bool {
	if blankOwnership(actorID) {
		return false
	}
	for _, c := range query.Conditions {
		if c.Column == ccOwnershipColumn && !conditionValueEffective(c.Value) {
			return false
		}
	}
	return true
}

// buildWhere m_ 条件 WHERE 构建（白名单 + 参数化）
func buildWhere(conditions []spi.Condition, whitelist map[string]bool) (string, []interface{}) {
	var b strings.Builder
	var params []interface{}
	for _, c := range conditions {
		if !whitelist[c.Column] {
			continue // 不在白名单，丢弃
		}
		val := c.Value
		// issues/129 案 A 第二层：归属谓词列拿到空值 ⇒ 空页（AND 1=0），而不是"这条条件不加"。
		// 门面已把空串归一化成缺省 user1（facade.operatorArg），这一道防的是绕过门面直接调
		// 仓储的调用方与将来的门面改动——只留门面那半不算修完（Java buildWhere/Rust 1.0.17 同为两层）。
		// 只收归属列：下面两句"空值当作没填"是 PageQuery 对 m_LIKE_* 等**可选过滤**的通用放行，
		// 照字面改成"空值即空页"会把可选过滤一起改坏。
		if blankCondValue(val) && strings.EqualFold(c.Operator, "EQ") && ownershipColumns[c.Column] {
			b.WriteString(" AND 1=0")
			continue
		}
		if val == nil {
			continue
		}
		if sv, ok := val.(string); ok && sv == "" {
			continue
		}
		switch strings.ToUpper(c.Operator) {
		case "EQ":
			b.WriteString(" AND " + c.Column + " = ?")
			params = append(params, val)
		case "NE":
			b.WriteString(" AND " + c.Column + " <> ?")
			params = append(params, val)
		case "LIKE":
			b.WriteString(" AND " + c.Column + " LIKE ?")
			params = append(params, "%"+fmt.Sprint(val)+"%")
		case "LLIKE":
			b.WriteString(" AND " + c.Column + " LIKE ?")
			params = append(params, "%"+fmt.Sprint(val))
		case "RLIKE":
			b.WriteString(" AND " + c.Column + " LIKE ?")
			params = append(params, fmt.Sprint(val)+"%")
		case "GT":
			b.WriteString(" AND " + c.Column + " > ?")
			params = append(params, val)
		case "GE":
			b.WriteString(" AND " + c.Column + " >= ?")
			params = append(params, val)
		case "LT":
			b.WriteString(" AND " + c.Column + " < ?")
			params = append(params, val)
		case "LE":
			b.WriteString(" AND " + c.Column + " <= ?")
			params = append(params, val)
		case "IN", "NIN":
			if list, ok := val.([]interface{}); ok && len(list) > 0 {
				marks := strings.TrimSuffix(strings.Repeat("?,", len(list)), ",")
				op := "IN"
				if strings.ToUpper(c.Operator) == "NIN" {
					op = "NOT IN"
				}
				b.WriteString(" AND " + c.Column + " " + op + " (" + marks + ")")
				params = append(params, list...)
			}
		}
	}
	return b.String(), params
}

func filterWhere(done bool, filter string) string {
	if done {
		return " AND t.task_state <> 10 AND t.operator = ?"
	}
	return " AND t.task_state = 10 AND pta.actor_id = ?"
}

// normPage 归一化分页参数
func normPage(query spi.PageQuery) (int, int) {
	pageNum, pageSize := query.PageNum, query.PageSize
	if pageNum <= 0 {
		pageNum = 1
	}
	if pageSize <= 0 {
		pageSize = 10
	}
	return pageNum, pageSize
}

// ─── 统计（v1.8.25，issues/103，对齐 Java stats SPI 9 方法）──

func (r *Repository) QueryInstancesForStats(ctx context.Context, stateIn []int, timeField string, start, end *time.Time) ([]model.InstanceStatsRow, error) {
	col := "t.create_time"
	if timeField == "updateTime" {
		col = "t.update_time"
	}
	sql := "SELECT t.id, t.state, t.create_time, t.process_define_id, t.operator FROM wf_process_instance t WHERE 1=1"
	var args []interface{}
	if len(stateIn) > 0 {
		ph := make([]string, len(stateIn))
		for i, s := range stateIn {
			ph[i] = "?"
			args = append(args, s)
		}
		sql += " AND t.state IN (" + strings.Join(ph, ",") + ")"
	}
	if start != nil {
		sql += " AND " + col + " >= ?"
		args = append(args, *start)
	}
	if end != nil {
		sql += " AND " + col + " < DATE_ADD(?, INTERVAL 1 SECOND)"
		args = append(args, *end)
	}
	rows, err := r.conn(ctx).QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []model.InstanceStatsRow
	for rows.Next() {
		var row model.InstanceStatsRow
		if err := rows.Scan(&row.ID, &row.State, &nullTimeScan{&row.CreateTime}, &row.DefineID, &nullStrScan{&row.Operator}); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func (r *Repository) QueryTasksForStats(ctx context.Context, state *int, start, end *time.Time) ([]model.TaskStatsRow, error) {
	sql := "SELECT t.id, t.process_instance_id, t.task_state, t.perform_type, t.operator, t.display_name, t.create_time, t.finish_time, t.expire_time FROM wf_process_task t WHERE 1=1"
	var args []interface{}
	if state != nil {
		sql += " AND t.task_state = ?"
		args = append(args, *state)
	}
	if start != nil {
		sql += " AND t.finish_time >= ?"
		args = append(args, *start)
	}
	if end != nil {
		sql += " AND t.finish_time < DATE_ADD(?, INTERVAL 1 SECOND)"
		args = append(args, *end)
	}
	rows, err := r.conn(ctx).QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []model.TaskStatsRow
	for rows.Next() {
		var row model.TaskStatsRow
		var operator string
		if err := rows.Scan(&row.ID, &row.ProcessInstanceID, &row.TaskState, &row.PerformType,
			&nullStrScan{&operator}, &nullStrScan{&row.DisplayName},
			&nullTimePtrScan{&row.CreateTime}, &nullTimePtrScan{&row.FinishTime},
			&nullTimePtrScan{&row.ExpireTime}); err != nil {
			return nil, err
		}
		row.Operator = operator
		result = append(result, row)
	}
	return result, rows.Err()
}

func (r *Repository) StatsAvgCompletedDurationSeconds(ctx context.Context, start, end *time.Time) (int, error) {
	sql := `SELECT COALESCE(ROUND(AVG(
		TIMESTAMPDIFF(SECOND, i.create_time, (
			SELECT MAX(t.finish_time) FROM wf_process_task t WHERE t.process_instance_id = i.id AND t.finish_time IS NOT NULL
		))
	)), 0) AS avg_sec
	FROM wf_process_instance i
	WHERE i.state = 20`
	var args []interface{}
	if start != nil {
		sql += " AND i.create_time >= ?"
		args = append(args, *start)
	}
	if end != nil {
		sql += " AND i.create_time < DATE_ADD(?, INTERVAL 1 SECOND)"
		args = append(args, *end)
	}
	var avgSec float64
	if err := r.conn(ctx).QueryRowContext(ctx, sql, args...).Scan(&avgSec); err != nil {
		return 0, err
	}
	return int(avgSec), nil
}

func (r *Repository) StatsPendingAndOverdueCount(ctx context.Context) (pending int, overdue int, err error) {
	// issues/125：逾期判据的 now 由引擎侧供给并绑参，SQL 文本里不留 NOW()
	// （NOW() 走数据库会话时区，与 expire_time 所写的引擎钟可以差一个时区偏移）。
	query := `SELECT
		COUNT(*) AS pending,
		SUM(CASE WHEN t.expire_time IS NOT NULL AND t.expire_time < ? THEN 1 ELSE 0 END) AS overdue
	FROM wf_process_task t WHERE t.task_state = 10`
	var overduePtr sql.NullInt64
	if err := r.conn(ctx).QueryRowContext(ctx, query, r.statsNow()).Scan(&pending, &overduePtr); err != nil {
		return 0, 0, err
	}
	if overduePtr.Valid {
		overdue = int(overduePtr.Int64)
	}
	return pending, overdue, nil
}

func (r *Repository) StatsCompletedTaskAggregate(ctx context.Context) (total, countersign, onTime, onTimeDenom int, err error) {
	query := `SELECT
		COUNT(*) AS total,
		SUM(CASE WHEN t.perform_type = 1 THEN 1 ELSE 0 END) AS countersign,
		SUM(CASE WHEN t.expire_time IS NOT NULL THEN 1 ELSE 0 END) AS on_time_denom,
		SUM(CASE WHEN t.expire_time IS NOT NULL AND t.finish_time IS NOT NULL AND t.finish_time <= t.expire_time THEN 1 ELSE 0 END) AS on_time
	FROM wf_process_task t WHERE t.task_state = 20`
	var countersignPtr, onTimePtr sql.NullInt64
	if err := r.conn(ctx).QueryRowContext(ctx, query).Scan(&total, &countersignPtr, &onTimeDenom, &onTimePtr); err != nil {
		return 0, 0, 0, 0, err
	}
	if countersignPtr.Valid {
		countersign = int(countersignPtr.Int64)
	}
	if onTimePtr.Valid {
		onTime = int(onTimePtr.Int64)
	}
	return total, countersign, onTime, onTimeDenom, nil
}

func (r *Repository) StatsStuckNodeGroup(ctx context.Context, limit int) ([]map[string]interface{}, error) {
	sql := `SELECT t.display_name AS k, COUNT(*) AS cnt
	FROM wf_process_task t
	WHERE t.task_state = 10 AND t.display_name IS NOT NULL AND t.display_name <> ''
	GROUP BY t.display_name
	ORDER BY cnt DESC
	LIMIT ?`
	rows, err := r.conn(ctx).QueryContext(ctx, sql, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []map[string]interface{}
	for rows.Next() {
		var k string
		var cnt int
		if err := rows.Scan(&nullStrScan{&k}, &cnt); err != nil {
			return nil, err
		}
		result = append(result, map[string]interface{}{"key": k, "count": cnt})
	}
	return result, rows.Err()
}

func (r *Repository) StatsStuckApproverGroup(ctx context.Context, limit int) ([]map[string]interface{}, error) {
	sql := `SELECT pta.actor_id AS k, COUNT(DISTINCT t.id) AS cnt
	FROM wf_process_task t
	JOIN wf_process_task_actor pta ON pta.process_task_id = t.id
	WHERE t.task_state = 10
	GROUP BY pta.actor_id
	ORDER BY cnt DESC
	LIMIT ?`
	rows, err := r.conn(ctx).QueryContext(ctx, sql, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []map[string]interface{}
	for rows.Next() {
		var k string
		var cnt int
		if err := rows.Scan(&nullStrScan{&k}, &cnt); err != nil {
			return nil, err
		}
		result = append(result, map[string]interface{}{"key": k, "count": cnt})
	}
	return result, rows.Err()
}

func (r *Repository) StatsDefineGroup(ctx context.Context, start, end *time.Time, limit int) ([]map[string]interface{}, error) {
	// D 对齐内置线 mapper：count 全实例（无 state 过滤）、inner join define、
	// avg 仅对 state=20 且有 finish 的实例聚合（MAX(task.finish_time) - create_time）
	query := `SELECT d.name AS k, d.display_name AS lbl, COUNT(*) AS cnt,
	ROUND(AVG(CASE WHEN i.state = 20 AND sub.maxft IS NOT NULL
		THEN TIMESTAMPDIFF(SECOND, i.create_time, sub.maxft) END)) AS avg_dur
	FROM wf_process_instance i
	JOIN wf_process_define d ON d.id = i.process_define_id
	LEFT JOIN (SELECT process_instance_id, MAX(finish_time) AS maxft
		FROM wf_process_task GROUP BY process_instance_id) sub
		ON sub.process_instance_id = i.id
	WHERE 1=1`
	var args []interface{}
	if start != nil {
		query += " AND i.create_time >= ?"
		args = append(args, *start)
	}
	if end != nil {
		query += " AND i.create_time < DATE_ADD(?, INTERVAL 1 SECOND)"
		args = append(args, *end)
	}
	query += " GROUP BY d.id, d.name, d.display_name ORDER BY cnt DESC LIMIT ?"
	args = append(args, limit)
	rows, err := r.conn(ctx).QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []map[string]interface{}
	for rows.Next() {
		var k, lbl string
		var cnt int
		var avgDur sql.NullFloat64
		if err := rows.Scan(&nullStrScan{&k}, &nullStrScan{&lbl}, &cnt, &avgDur); err != nil {
			return nil, err
		}
		var avg interface{}
		if avgDur.Valid {
			avg = int(avgDur.Float64)
		}
		result = append(result, map[string]interface{}{"key": k, "label": lbl, "count": cnt, "avgDurationSeconds": avg})
	}
	return result, rows.Err()
}

func (r *Repository) StatsCompletedInstanceDurations(ctx context.Context, start, end *time.Time) ([]int, error) {
	sql := `SELECT TIMESTAMPDIFF(SECOND, i.create_time, (
		SELECT MAX(t.finish_time) FROM wf_process_task t WHERE t.process_instance_id = i.id AND t.finish_time IS NOT NULL
	)) AS dur
	FROM wf_process_instance i
	WHERE i.state = 20`
	var args []interface{}
	if start != nil {
		sql += " AND i.create_time >= ?"
		args = append(args, *start)
	}
	if end != nil {
		sql += " AND i.create_time < DATE_ADD(?, INTERVAL 1 SECOND)"
		args = append(args, *end)
	}
	rows, err := r.conn(ctx).QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var durations []int
	for rows.Next() {
		var dur int
		if err := rows.Scan(&dur); err != nil {
			return nil, err
		}
		durations = append(durations, dur)
	}
	return durations, rows.Err()
}
