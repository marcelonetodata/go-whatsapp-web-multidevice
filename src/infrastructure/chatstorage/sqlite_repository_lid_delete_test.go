package chatstorage

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	domain "github.com/aldinokemal/go-whatsapp-web-multidevice/domains/chatstorage"
	"github.com/aldinokemal/go-whatsapp-web-multidevice/infrastructure/whatsapp"
	"github.com/aldinokemal/go-whatsapp-web-multidevice/pkg/sqlite"
	"github.com/stretchr/testify/require"
)

func TestPendingLIDDeleteSurvivesRestart(t *testing.T) {
	const device, other, lid, phone, group = "device-a", "device-b", "990002@lid", "15550100002@s.whatsapp.net", "42001@g.us"
	const id = "same-id"
	for _, tc := range []struct{ eventChat, storedChat string }{{lid, phone}, {phone, lid}} {
		t.Run(tc.eventChat, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "chats.db")
			open := func() *SQLiteRepository {
				db, err := sql.Open(sqlite.DriverName, path)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				repo := &SQLiteRepository{db: db}
				require.NoError(t, repo.InitializeSchema())
				return repo
			}
			repo := open()
			for _, target := range []struct{ device, chat string }{{device, tc.storedChat}, {device, group}, {other, tc.storedChat}} {
				require.NoError(t, repo.StoreMessage(&domain.Message{DeviceID: target.device, ChatJID: target.chat,
					Sender: target.chat, ID: id, Content: "history", Timestamp: time.Unix(1700000000, 0)}))
			}
			require.NoError(t, repo.StoreReaction(&domain.Reaction{DeviceID: device, ChatJID: tc.storedChat,
				MessageID: id, ReactorJID: device, Emoji: "👍", Timestamp: time.Unix(1700000010, 0)}))
			require.NoError(t, repo.UpsertPollDefinition(&domain.PollDefinition{
				DeviceID: device, ChatJID: tc.storedChat, PollMessageID: id, Question: "When?",
			}))
			for _, owner := range []string{device, other} {
				ctx := whatsapp.ContextWithDevice(t.Context(), whatsapp.NewDeviceInstance(owner, nil, repo))
				for range 2 {
					deleted, err := repo.DeleteMessageForMe(ctx, owner, tc.eventChat, id)
					require.NoError(t, err)
					require.Nil(t, deleted, "the other address is not verified yet")
				}
			}
			require.NoError(t, repo.db.Close())
			repo = open()
			pending, err := repo.ListLIDChats(t.Context(), device, "", 10)
			require.NoError(t, err)
			require.Equal(t, []string{lid}, pending)

			// An interrupted consume must leave both the data and the intent retryable.
			_, err = repo.db.Exec("CREATE TRIGGER fail_consume BEFORE DELETE ON pending_lid_chat_deletes BEGIN SELECT RAISE(ABORT,'injected'); END")
			require.NoError(t, err)
			require.Error(t, repo.ReconcileLIDChat(t.Context(), device, lid, phone))
			saved, err := repo.GetMessageByIDChatAndDevice(device, tc.storedChat, id)
			require.NoError(t, err)
			require.NotNil(t, saved)
			_, err = repo.db.Exec("DROP TRIGGER fail_consume")
			require.NoError(t, err)

			for range 2 {
				require.NoError(t, repo.ReconcileLIDChat(t.Context(), device, lid, phone))
			}
			for _, address := range []string{lid, phone} {
				saved, err := repo.GetMessageByIDChatAndDevice(device, address, id)
				require.NoError(t, err)
				require.Nil(t, saved)
				poll, err := repo.GetPollDefinition(device, address, id)
				require.NoError(t, err)
				require.Nil(t, poll)
			}
			for _, target := range []struct{ device, chat string }{{device, group}, {other, tc.storedChat}} {
				saved, err := repo.GetMessageByIDChatAndDevice(target.device, target.chat, id)
				require.NoError(t, err)
				require.NotNil(t, saved)
			}
			var count int
			require.NoError(t, repo.db.QueryRow("SELECT count(*) FROM message_reactions WHERE device_id=?", device).Scan(&count))
			require.Zero(t, count)
			for owner, want := range map[string]int{device: 0, other: 1} {
				require.NoError(t, repo.db.QueryRow("SELECT count(*) FROM pending_lid_chat_deletes WHERE device_id=?", owner).Scan(&count))
				require.Equal(t, want, count)
			}
		})
	}
}

func TestPendingLIDDeletePurge(t *testing.T) {
	repo := newTestSQLiteRepository(t)
	_, err := repo.db.Exec("INSERT INTO pending_lid_chat_deletes VALUES ('a','111@lid','id'),('b','111@lid','id')")
	require.NoError(t, err)
	require.NoError(t, repo.DeleteDeviceData("a"))
	var remaining string
	require.NoError(t, repo.db.QueryRow("SELECT device_id FROM pending_lid_chat_deletes").Scan(&remaining))
	require.Equal(t, "b", remaining)
	require.NoError(t, repo.TruncateAllChats())
	var count int
	require.NoError(t, repo.db.QueryRow("SELECT count(*) FROM pending_lid_chat_deletes").Scan(&count))
	require.Zero(t, count)
}
