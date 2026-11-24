package ads

import (
	"context"
	"fmt"
)

// restoreMissingLocked re-adds every wanted subscription that is not live, as a
// first subscribe would; nothing is held back. Caller holds resubscribeMu.
func (sess *Session) restoreMissingLocked(ctx context.Context) error {
	sess.notifications.lock.Lock()
	all := make([]pendingNotification, len(sess.notifications.pending))
	copy(all, sess.notifications.pending)
	ch := sess.notifications.notificationChannel
	liveNames := sess.notifications.liveNotificationNames()
	sess.notifications.lock.Unlock()
	if ch == nil {
		return nil
	}
	var todo []pendingNotification
	for _, p := range all {
		if _, ok := liveNames[symbolKey(p.Config.SymbolName)]; !ok {
			todo = append(todo, p)
		}
	}
	todo = sess.filterValidPending(todo)
	if len(todo) == 0 {
		return nil
	}
	cfgs := make([]NotificationConfig, len(todo))
	for i, p := range todo {
		cfgs[i] = p.Config
	}
	if _, err := sess.AddSymbolNotifications(ctx, cfgs, ch); err != nil {
		return fmt.Errorf("re-adding %d missing subscriptions: %w", len(cfgs), err)
	}
	return nil
}
