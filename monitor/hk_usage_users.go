package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// HKTrackedUser is the Hong Kong part of the watch list. User IDs repeat across
// sites and mean different people, and TrackedUser feeds customer bills and the
// customer portal, so the two lists never share a table. A removed user keeps
// its row: the same-name sync must not bring back what was removed by hand.
type HKTrackedUser struct {
	UserID    int64  `gorm:"primaryKey;autoIncrement:false;column:user_id" json:"user_id"`
	Username  string `gorm:"size:255" json:"username"`
	GroupID   int64  `gorm:"index" json:"group_id"`
	Note      string `gorm:"size:200" json:"note"`
	AddedAt   int64  `json:"added_at"`
	Active    bool   `gorm:"index" json:"-"`
	UpdatedAt int64  `gorm:"autoUpdateTime:false" json:"-"`
}

// HKTrackedUserAudit records who changed the Hong Kong list. UsageMemberAudit
// cannot: its rows are keyed by main-site user IDs and checked against them.
type HKTrackedUserAudit struct {
	ID            int64  `gorm:"primaryKey"`
	Action        string `gorm:"size:32"`
	UserID        int64  `gorm:"index"`
	Username      string `gorm:"size:255"`
	BeforeGroupID int64
	AfterGroupID  int64
	Actor         string `gorm:"size:64"`
	CreatedAt     int64
}

var (
	errHKUserInput  = errors.New("香港站用户参数无效")
	errHKNotRunning = errors.New("香港站导入未启用")
	hkUserSyncMu    sync.Mutex
)

func hkUserError(format string, args ...any) error {
	return fmt.Errorf("%w：%s", errHKUserInput, fmt.Sprintf(format, args...))
}

func (m *Monitor) registerHKUserRoutes(r *gin.Engine, reports *gin.RouterGroup) {
	reports.GET("/usage/sites/hk/users", m.listHKUsers)
	root := r.Group("/usage/sites/hk", m.requireRole(roleRoot))
	root.POST("/users", m.hkUserChange(func(c *gin.Context, in hkUserInput) (gin.H, error) {
		if in.SameCompany {
			var err error
			if in.GroupID, err = m.mainCompanyOf(c.Request.Context(), in.Input); err != nil {
				return nil, err
			}
		}
		u, err := m.addHKUser(c.Request.Context(), in.Input, in.GroupID, c.GetString("uname"))
		return gin.H{"user": u}, err
	}))
	root.POST("/users/delete", m.hkUserChange(func(c *gin.Context, in hkUserInput) (gin.H, error) {
		return nil, m.updateHKUser(c.Request.Context(), in.UserID, "remove", c.GetString("uname"), func(_ *gorm.DB, u *HKTrackedUser) error {
			u.Active = false
			return nil
		})
	}))
	root.POST("/users/group", m.hkUserChange(func(c *gin.Context, in hkUserInput) (gin.H, error) {
		return nil, m.updateHKUser(c.Request.Context(), in.UserID, "company", c.GetString("uname"), func(tx *gorm.DB, u *HKTrackedUser) error {
			u.GroupID = in.GroupID
			return hkCompanyExists(tx, in.GroupID)
		})
	}))
	root.POST("/users/note", m.hkUserChange(func(c *gin.Context, in hkUserInput) (gin.H, error) {
		note := []rune(strings.TrimSpace(in.Note))
		if len(note) > 200 {
			return nil, hkUserError("备注不能超过 200 个字")
		}
		return nil, m.updateHKUser(c.Request.Context(), in.UserID, "note", c.GetString("uname"), func(_ *gorm.DB, u *HKTrackedUser) error {
			u.Note = string(note)
			return nil
		})
	}))
	root.POST("/users/sync", m.serveHKUserSync)
}

type hkUserInput struct {
	Input       string `json:"input"`
	UserID      int64  `json:"user_id"`
	GroupID     int64  `json:"group_id"`
	SameCompany bool   `json:"same_company"` // take the company of the main-site namesake
	Note        string `json:"note"`
}

func (m *Monitor) hkUserChange(change func(*gin.Context, hkUserInput) (gin.H, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		var in hkUserInput
		if err := c.ShouldBindJSON(&in); err != nil || in.GroupID < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请求内容无效"})
			return
		}
		out, err := change(c, in)
		if err != nil {
			hkUserFail(c, err)
			return
		}
		if out == nil {
			out = gin.H{}
		}
		out["ok"] = true
		c.JSON(http.StatusOK, out)
	}
}

func hkUserFail(c *gin.Context, err error) {
	if errors.Is(err, errHKUserInput) {
		_, text, _ := strings.Cut(err.Error(), "：")
		c.JSON(http.StatusBadRequest, gin.H{"error": text})
		return
	}
	slog.Warn("香港站用户名单操作失败", "err", err)
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "香港站用户名单暂时无法处理，请稍后重试"})
}

// readHKNames returns the names known at the Hong Kong site and their time.
func (m *Monitor) readHKNames(ctx context.Context) (map[int64]string, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
	if err != nil {
		return nil, 0, err
	}
	defer db.Close()
	names, err := store.ReadNames(ctx, siteusage.HongKongSite, siteusage.NameUser)
	if err != nil {
		return nil, 0, err
	}
	at, err := store.NamesAt(ctx, siteusage.HongKongSite)
	return names, at, err
}

type hkUserView struct {
	HKTrackedUser
	GroupName  string `json:"group_name"`
	MainUserID *int64 `json:"main_user_id"` // same name at the main site; 0 none, null unknown
}

func (m *Monitor) listHKUsers(c *gin.Context) {
	ctx := c.Request.Context()
	var rows []HKTrackedUser
	if err := m.storeDB.WithContext(ctx).Where("active = ?", true).Order("added_at, user_id").Find(&rows).Error; err != nil {
		hkUserFail(c, err)
		return
	}
	names, at, err := m.readHKNames(ctx)
	if err != nil { // the list itself is local and still correct
		slog.Warn("香港站用户名读取失败，沿用名单中的名称", "err", err)
	}
	for i := range rows {
		if name := names[rows[i].UserID]; name != "" {
			rows[i].Username = name
		}
	}
	same, complete, err := m.mainUsersByName(ctx, rows)
	if err != nil {
		hkUserFail(c, err)
		return
	}
	groups := m.groupNameMap()
	out := make([]hkUserView, 0, len(rows))
	for _, u := range rows {
		v := hkUserView{HKTrackedUser: u, GroupName: groups[u.GroupID]}
		if id := same[u.Username]; id != 0 || complete {
			v.MainUserID = &id
		}
		out = append(out, v)
	}
	c.JSON(http.StatusOK, gin.H{"users": out, "names_at": at})
}

// currentMainNames replaces the names of the main watch list, saved when each
// user was added, with those last read from the main site.
func currentMainNames(db *gorm.DB, tracked []TrackedUser) error {
	var found []UserDirectoryEntry
	if err := db.Where("user_id IN ?", idsOf(tracked)).Find(&found).Error; err != nil {
		return err
	}
	names := make(map[int64]string, len(found))
	for _, u := range found {
		names[u.UserID] = u.Username
	}
	for i := range tracked {
		if name := names[tracked[i].UserID]; name != "" {
			tracked[i].Username = name
		}
	}
	return nil
}

// mainUsersByName looks the names up in the watch list and the local main-site
// directory. It reports false while the directory has never been filled: a
// missing name then proves nothing. Entries of deleted users stay in the
// directory, so the one seen last wins.
func (m *Monitor) mainUsersByName(ctx context.Context, rows []HKTrackedUser) (map[string]int64, bool, error) {
	var any int64
	if err := m.storeDB.WithContext(ctx).Model(&UserDirectoryEntry{}).Limit(1).Count(&any).Error; err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(rows))
	for _, u := range rows {
		if u.Username != "" {
			names = append(names, u.Username)
		}
	}
	var found []UserDirectoryEntry
	if err := m.storeDB.WithContext(ctx).Where("username IN ?", names).Order("synced_at, user_id").Find(&found).Error; err != nil {
		return nil, false, err
	}
	var tracked []TrackedUser
	if err := m.storeDB.WithContext(ctx).Find(&tracked).Error; err != nil {
		return nil, false, err
	}
	if err := currentMainNames(m.storeDB.WithContext(ctx), tracked); err != nil {
		return nil, false, err
	}
	out := make(map[string]int64, len(found)+len(tracked))
	for _, u := range tracked {
		out[u.Username] = u.UserID
	}
	for _, u := range found {
		out[u.Username] = u.UserID
	}
	return out, any > 0, nil
}

// hkIDsByName keeps the newest account of a name: a deleted one keeps its name
// here for its past usage.
func hkIDsByName(names map[int64]string) map[string]int64 {
	out := make(map[string]int64, len(names))
	for id, name := range names {
		out[name] = max(out[name], id)
	}
	return out
}

// resolveHKUser accepts an ID or a username. Like the main site, a number is
// an ID first, and names ignore case.
func resolveHKUser(names map[int64]string, input string) (int64, string, error) {
	in := strings.TrimSpace(input)
	if in == "" {
		return 0, "", hkUserError("请输入香港站的用户ID或用户名")
	}
	if len(names) == 0 {
		return 0, "", hkUserError("香港站的用户名还没有同步过来，请稍后再试")
	}
	if id, err := strconv.ParseInt(in, 10, 64); err == nil && names[id] != "" {
		return id, names[id], nil
	}
	if id := hkIDsByName(names)[in]; id != 0 {
		return id, in, nil
	}
	var found int64
	for id, name := range names {
		if strings.EqualFold(name, in) {
			if found != 0 {
				return 0, "", hkUserError("有多个用户名只是大小写不同，请改用用户ID添加")
			}
			found = id
		}
	}
	if found == 0 {
		return 0, "", hkUserError("香港站没有找到该用户（%s）。刚注册的用户约 10 分钟后才能查到", in)
	}
	return found, names[found], nil
}

func hkCompanyExists(tx *gorm.DB, id int64) error {
	if id == 0 {
		return nil
	}
	var n int64
	if err := tx.Model(&CustomerGroup{}).Where("id = ?", id).Count(&n).Error; err != nil {
		return err
	}
	if n == 0 {
		return hkUserError("所选公司不存在")
	}
	return nil
}

func (m *Monitor) hkUserTx(ctx context.Context, change func(*gorm.DB) error) error {
	usageMemberMutationMu.Lock() // also guards deleting a company
	defer usageMemberMutationMu.Unlock()
	return m.storeDB.WithContext(ctx).Transaction(change)
}

func saveHKUser(tx *gorm.DB, u HKTrackedUser, action, actor string, beforeGroup int64) error {
	now := time.Now().Unix()
	u.UpdatedAt = now
	if err := tx.Save(&u).Error; err != nil {
		return err
	}
	return tx.Create(&HKTrackedUserAudit{Action: action, UserID: u.UserID, Username: u.Username,
		BeforeGroupID: beforeGroup, AfterGroupID: u.GroupID, Actor: actor, CreatedAt: now}).Error
}

func (m *Monitor) addHKUser(ctx context.Context, input string, groupID int64, actor string) (HKTrackedUser, error) {
	names, _, err := m.readHKNames(ctx)
	if err != nil {
		return HKTrackedUser{}, err
	}
	id, name, err := resolveHKUser(names, input)
	if err != nil {
		return HKTrackedUser{}, err
	}
	var u HKTrackedUser
	err = m.hkUserTx(ctx, func(tx *gorm.DB) error {
		if err := hkCompanyExists(tx, groupID); err != nil {
			return err
		}
		known, err := loadHKUsers(tx)
		if err != nil {
			return err
		}
		old, exists := known.byID[id]
		if exists && old.Active {
			if old.GroupID != groupID {
				return hkUserError("%s 已经在香港站名单里，要换公司请直接在下面的列表中修改", name)
			}
			u = old
			return nil
		}
		if known.active >= maxTrackedUsers {
			return hkUserError("香港站名单已达上限 %d 个", maxTrackedUsers)
		}
		u = HKTrackedUser{UserID: id, Username: name, GroupID: groupID, Note: old.Note, AddedAt: time.Now().Unix(), Active: true}
		return saveHKUser(tx, u, "add", actor, old.GroupID)
	})
	return u, err
}

// mainCompanyOf returns the company of the listed main-site user that carries
// the name of this Hong Kong user; zero when there is none.
func (m *Monitor) mainCompanyOf(ctx context.Context, input string) (int64, error) {
	names, _, err := m.readHKNames(ctx)
	if err != nil {
		return 0, err
	}
	_, name, err := resolveHKUser(names, input)
	if err != nil {
		return 0, err
	}
	var tracked []TrackedUser
	if err := m.storeDB.WithContext(ctx).Find(&tracked).Error; err != nil {
		return 0, err
	}
	if err := currentMainNames(m.storeDB.WithContext(ctx), tracked); err != nil {
		return 0, err
	}
	for _, u := range tracked {
		if u.Username == name {
			return u.GroupID, nil
		}
	}
	return 0, nil
}

type hkKnownUsers struct {
	byID   map[int64]HKTrackedUser
	active int
}

func loadHKUsers(tx *gorm.DB) (hkKnownUsers, error) {
	var rows []HKTrackedUser
	if err := tx.Find(&rows).Error; err != nil {
		return hkKnownUsers{}, err
	}
	out := hkKnownUsers{byID: make(map[int64]HKTrackedUser, len(rows))}
	for _, u := range rows {
		out.byID[u.UserID] = u
		if u.Active {
			out.active++
		}
	}
	return out, nil
}

func (m *Monitor) updateHKUser(ctx context.Context, id int64, action, actor string, change func(*gorm.DB, *HKTrackedUser) error) error {
	return m.hkUserTx(ctx, func(tx *gorm.DB) error {
		var u HKTrackedUser
		err := tx.First(&u, "user_id = ? AND active = ?", id, true).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return hkUserError("该用户不在香港站名单里")
		}
		if err != nil {
			return err
		}
		before := u.GroupID
		if err := change(tx, &u); err != nil {
			return err
		}
		return saveHKUser(tx, u, action, actor, before)
	})
}

// removeHKCompanyMembers is part of dissolving a company.
func removeHKCompanyMembers(tx *gorm.DB, groupID int64, actor string) error {
	var rows []HKTrackedUser
	if err := tx.Where("group_id = ?", groupID).Find(&rows).Error; err != nil {
		return err
	}
	for _, u := range rows {
		// Removed users lose the reference too: company IDs may be reused.
		u.Active, u.GroupID = false, 0
		if err := saveHKUser(tx, u, "company_dissolve", actor, groupID); err != nil {
			return err
		}
	}
	return nil
}

// companiesWithoutMembers counts both sites: a company may use only one.
func (m *Monitor) companiesWithoutMembers(groups []CustomerGroup) ([]int64, error) {
	var out []int64
	for _, g := range groups {
		var n int64
		if err := m.storeDB.Model(&TrackedUser{}).Where("group_id = ?", g.ID).Count(&n).Error; err != nil {
			return nil, err
		}
		hk, err := countHKCompanyMembers(m.storeDB, g.ID)
		if err != nil {
			return nil, err
		}
		if n+hk == 0 {
			out = append(out, g.ID)
		}
	}
	return out, nil
}

func countHKCompanyMembers(tx *gorm.DB, groupID int64) (int64, error) {
	var n int64
	err := tx.Model(&HKTrackedUser{}).Where("group_id = ? AND active = ?", groupID, true).Count(&n).Error
	return n, err
}

// hkUserSync reports one same-name sync, by username.
type hkUserSync struct {
	Added     []string `json:"added"`
	Company   []string `json:"company_filled"`   // was without a company, now the main site's
	Different []string `json:"company_differs"`  // left alone
	Removed   []string `json:"removed_by_hand"`  // left out
	Listed    int      `json:"already_listed"`   // nothing to do
	NotFound  int      `json:"not_at_hong_kong"` // main-site users without a namesake
}

// syncHKUsers lists every Hong Kong user that carries exactly the name of a
// listed main-site user, under the same company.
func (m *Monitor) syncHKUsers(ctx context.Context, names map[int64]string, actor string) (hkUserSync, error) {
	out := hkUserSync{Added: []string{}, Company: []string{}, Different: []string{}, Removed: []string{}}
	byName := hkIDsByName(names)
	err := m.hkUserTx(ctx, func(tx *gorm.DB) error {
		var tracked []TrackedUser
		if err := tx.Order("added_at, user_id").Find(&tracked).Error; err != nil {
			return err
		}
		if err := currentMainNames(tx, tracked); err != nil {
			return err
		}
		known, err := loadHKUsers(tx)
		if err != nil {
			return err
		}
		for _, u := range tracked {
			id := byName[u.Username]
			if u.Username == "" || id == 0 {
				out.NotFound++
				continue
			}
			old, exists := known.byID[id]
			switch {
			case exists && !old.Active:
				out.Removed = append(out.Removed, u.Username)
			case exists && old.GroupID == u.GroupID, exists && u.GroupID == 0:
				out.Listed++
			case exists && old.GroupID != 0:
				out.Different = append(out.Different, u.Username)
			case exists:
				old.GroupID = u.GroupID
				if err := saveHKUser(tx, old, "sync_company", actor, 0); err != nil {
					return err
				}
				out.Company = append(out.Company, u.Username)
			default:
				if known.active >= maxTrackedUsers {
					return hkUserError("香港站名单已达上限 %d 个", maxTrackedUsers)
				}
				added := HKTrackedUser{UserID: id, Username: u.Username, GroupID: u.GroupID, AddedAt: time.Now().Unix(), Active: true}
				if err := saveHKUser(tx, added, "sync_add", actor, 0); err != nil {
					return err
				}
				known.active++
				known.byID[id] = added
				out.Added = append(out.Added, u.Username)
			}
		}
		return nil
	})
	return out, err
}

// pullHKUsage asks the import loop for a turn now and waits for its result.
func (m *Monitor) pullHKUsage(ctx context.Context) error {
	if m.hkImportNow == nil {
		return errHKNotRunning
	}
	reply := make(chan error, 1)
	select {
	case m.hkImportNow <- reply:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Monitor) serveHKUserSync(c *gin.Context) {
	if !hkUserSyncMu.TryLock() {
		c.JSON(http.StatusConflict, gin.H{"error": "正在关联，请稍候"})
		return
	}
	defer hkUserSyncMu.Unlock()
	ctx := c.Request.Context()
	pull, cancel := context.WithTimeout(ctx, 20*time.Second)
	pullErr := m.pullHKUsage(pull)
	cancel()
	if pullErr != nil {
		slog.Warn("手动同步时香港站最新数据没有全部读到，按已有数据处理", "err", pullErr)
	}
	names, at, err := m.readHKNames(ctx)
	if err == nil && len(names) == 0 {
		err = hkUserError("香港站的用户名还没有同步过来，请稍后再试")
	}
	var out hkUserSync
	if err == nil {
		out, err = m.syncHKUsers(ctx, names, c.GetString("uname"))
	}
	if err != nil {
		hkUserFail(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "result": out, "latest": pullErr == nil, "names_at": at})
}
