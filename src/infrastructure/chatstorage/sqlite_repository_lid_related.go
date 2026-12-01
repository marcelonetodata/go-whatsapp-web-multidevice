package chatstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	domain "github.com/aldinokemal/go-whatsapp-web-multidevice/domains/chatstorage"
)

// The reaction key contains the reactor but not the chat. Only collapse two
// reactions when both belong to this chat. A collision with a third chat must
// fail the UPDATE (and hence the whole reconciliation) rather than overwrite it.
func moveLIDReactions(ctx context.Context, tx *sql.Tx, deviceID, lid, phone string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT l.message_id, CAST(l.reaction_timestamp AS TEXT), CAST(p.reaction_timestamp AS TEXT)
		FROM message_reactions l JOIN message_reactions p
		  ON l.device_id = p.device_id AND l.message_id = p.message_id
		WHERE l.device_id = ? AND l.reactor_jid = ? AND p.reactor_jid = ?
		  AND l.chat_jid IN (?, ?) AND p.chat_jid IN (?, ?)`,
		deviceID, lid, phone, lid, phone, lid, phone)
	if err != nil {
		return err
	}
	defer rows.Close()
	type supersededReaction struct {
		messageID, reactor string
		latest             time.Time
	}
	var superseded []supersededReaction
	for rows.Next() {
		var reaction supersededReaction
		var lidAt, phoneAt time.Time
		if err := rows.Scan(&reaction.messageID, lidTimestamp{&lidAt}, lidTimestamp{&phoneAt}); err != nil {
			return err
		}
		reaction.reactor, reaction.latest = lid, phoneAt
		if lidAt.After(phoneAt) {
			reaction.reactor, reaction.latest = phone, lidAt
		}
		superseded = append(superseded, reaction)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, reaction := range superseded {
		if _, err := tx.ExecContext(ctx, `DELETE FROM message_reactions
			WHERE device_id = ? AND message_id = ? AND reactor_jid = ? AND chat_jid IN (?, ?)`,
			deviceID, reaction.messageID, reaction.reactor, lid, phone); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE message_reactions SET reaction_timestamp=?1
			WHERE device_id=?2 AND message_id=?3 AND reactor_jid IN (?4,?5) AND chat_jid IN (?4,?5)`,
			formatMessageTime(reaction.latest), deviceID, reaction.messageID, lid, phone); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE message_reactions
		SET chat_jid = ?, reactor_jid = CASE WHEN reactor_jid = ? THEN ? ELSE reactor_jid END
		WHERE device_id = ? AND (chat_jid = ? OR (chat_jid = ? AND reactor_jid = ?))`,
		phone, lid, phone, deviceID, lid, phone, lid)
	return err
}

func moveLIDPolls(ctx context.Context, tx *sql.Tx, deviceID, lid, phone string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT l.poll_message_id, l.options_json, CAST(l.created_at AS TEXT), CAST(l.updated_at AS TEXT),
		       p.options_json, CAST(p.created_at AS TEXT), CAST(p.updated_at AS TEXT)
		FROM poll_definitions l JOIN poll_definitions p
		  ON l.device_id = p.device_id AND l.poll_message_id = p.poll_message_id
		WHERE l.device_id = ? AND l.chat_jid = ? AND p.chat_jid = ?`, deviceID, lid, phone)
	if err != nil {
		return err
	}
	defer rows.Close()
	type pollMerge struct {
		id, keep, remove, options string
		createdAt, updatedAt      time.Time
	}
	var merges []pollMerge
	for rows.Next() {
		var merge pollMerge
		var lidOptions, phoneOptions string
		var lidCreated, lidUpdated, phoneCreated, phoneUpdated time.Time
		if err := rows.Scan(&merge.id, &lidOptions, lidTimestamp{&lidCreated}, lidTimestamp{&lidUpdated},
			&phoneOptions, lidTimestamp{&phoneCreated}, lidTimestamp{&phoneUpdated}); err != nil {
			return err
		}
		merge.createdAt = phoneCreated
		if lidCreated.Before(phoneCreated) {
			merge.createdAt = lidCreated
		}
		merge.keep, merge.remove, merge.updatedAt = phone, lid, phoneUpdated
		newer, older := phoneOptions, lidOptions
		if lidUpdated.After(phoneUpdated) {
			merge.keep, merge.remove, merge.updatedAt = lid, phone, lidUpdated
			newer, older = lidOptions, phoneOptions
		}
		merge.options, err = mergePollOptions(newer, older, merge.updatedAt, true)
		if err != nil {
			return err
		}
		merges = append(merges, merge)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, merge := range merges {
		if _, err := tx.ExecContext(ctx, `UPDATE poll_definitions SET options_json = ?, created_at = ?, updated_at = ?
			WHERE device_id = ? AND chat_jid = ? AND poll_message_id = ?`,
			merge.options, formatMessageTime(merge.createdAt), formatMessageTime(merge.updatedAt), deviceID, merge.keep, merge.id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM poll_definitions
			WHERE device_id = ? AND chat_jid = ? AND poll_message_id = ?`,
			deviceID, merge.remove, merge.id); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE poll_definitions SET chat_jid = ?
		WHERE device_id = ? AND chat_jid = ?`, phone, deviceID, lid)
	return err
}

// A full edit replaces its catalogue. Keep independent adds newer than that
// edit. Across split/partial rows older GOWA versions stored no add times.
func mergePollOptions(newer, older string, definitionAt time.Time, keepUnstamped bool) (string, error) {
	var merged, existing []domain.PollOption
	if err := json.Unmarshal([]byte(newer), &merged); err != nil {
		return "", err
	}
	if err := json.Unmarshal([]byte(older), &existing); err != nil {
		return "", err
	}
	positions := make(map[string]int, len(merged))
	for i, option := range merged {
		positions[option.Hash] = i
	}
	for _, option := range existing {
		if !option.AddedAt.After(definitionAt) && !(keepUnstamped && option.AddedAt.IsZero()) {
			continue
		}
		if i, ok := positions[option.Hash]; ok {
			if option.AddedAt.After(merged[i].AddedAt) {
				merged[i].AddedAt = option.AddedAt
			}
			continue
		}
		positions[option.Hash] = len(merged)
		merged = append(merged, option)
	}
	encoded, err := json.Marshal(merged)
	return string(encoded), err
}
