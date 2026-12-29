(function () {
  const isPreviewMode = new URLSearchParams(window.location.search).get('preview') === '1';

  function createPreviewStore() {
    const now = '2026-12-28T09:00:00Z';
    const yesterday = '2026-12-27T09:00:00Z';
    const accounts = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        display_name: 'Primary Archive',
        kind: 'user',
        auth_state: 'authorized',
        phone: '+1 ***-***-0100',
        session_name: 'acct_primary',
        session_dir: '/home/archive/sessions',
        last_error: null,
        updated_at: now,
        auth_updated_at: now,
        raw_json: null,
      },
      {
        source: 'telegram',
        account_id: 'acct-research',
        display_name: 'Research Mirror',
        kind: 'user',
        auth_state: 'needs_login',
        phone: '+1 ***-***-0199',
        session_name: 'acct_research',
        session_dir: '/home/archive/sessions',
        last_error: 'awaiting login code',
        updated_at: yesterday,
        auth_updated_at: yesterday,
        raw_json: null,
      },
    ];

    const policies = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100001,
        topic_id: 0,
        enabled: true,
        capture_text: true,
        capture_media_metadata: true,
        download_media: true,
        download_stickers: false,
        tags: 'engineering,announcements',
        updated_at: now,
      },
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100002,
        topic_id: 0,
        enabled: true,
        capture_text: true,
        capture_media_metadata: true,
        download_media: false,
        download_stickers: false,
        tags: 'research,notes',
        updated_at: yesterday,
      },
    ];

    const origins = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100001,
        topic_id: 0,
        origin_type: 'channel',
        parent_origin_id: null,
        title: 'Engineering Announcements',
        username: 'eng_announcements',
        is_forum: false,
        important: true,
        archived_at: null,
        last_message_at: now,
        discovered_at: yesterday,
        updated_at: now,
        parent_title: null,
        backup_policy: { ...policies[0] },
        effective_backup_policy: { ...policies[0] },
        policy_source: 'self',
        raw_json: null,
      },
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100002,
        topic_id: 0,
        origin_type: 'supergroup',
        parent_origin_id: null,
        title: 'Research Digest',
        username: 'research_digest',
        is_forum: false,
        important: false,
        archived_at: null,
        last_message_at: yesterday,
        discovered_at: yesterday,
        updated_at: yesterday,
        parent_title: null,
        backup_policy: { ...policies[1] },
        effective_backup_policy: { ...policies[1] },
        policy_source: 'self',
        raw_json: null,
      },
    ];

    const participants = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100001,
        user_id: 100001,
        username: 'alice_eng',
        display_name: 'Alice Example',
        is_bot: false,
        role: 'admin',
        last_seen_at: now,
        updated_at: now,
        raw_json: null,
      },
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100002,
        user_id: 100002,
        username: 'bob_res',
        display_name: 'Bob Example',
        is_bot: false,
        role: 'member',
        last_seen_at: yesterday,
        updated_at: yesterday,
        raw_json: null,
      },
    ];

    const cursors = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100001,
        topic_id: 0,
        last_message_id: 4102,
        history_scanned_through_id: 3960,
        observed_max_message_id: 4102,
        last_message_at: now,
        last_backfill_at: now,
        backfill_head_message_id: 4102,
        backfill_status: 'complete',
        backfill_error: null,
        backfill_count: 142,
        updated_at: now,
        origin_title: 'Engineering Announcements',
        raw_json: null,
      },
    ];

    const media = [
      {
        source: 'telegram',
        account_id: 'acct-primary',
        chat_id: -100100001,
        message_id: 4102,
        file_index: 0,
        file_path: '/home/archive/media/acct-primary/architecture-diagram.svg',
        filename: 'architecture-diagram.svg',
        file_extension: 'svg',
        media_type: 'image',
        media_kind: 'photo',
        mime_type: 'image/svg+xml',
        file_size: 642,
        downloaded_at: now,
        chat_title: 'Engineering Announcements',
        origin_title: 'Engineering Announcements',
        content_type: 'image/svg+xml',
        preview_kind: 'image',
        access_url: '/sync/media-files/content?preview=1&id=1',
        download_url: '/sync/media-files/content?preview=1&id=1&download=true',
        raw_json: null,
      },
      {
        source: 'telegram',
        account_id: 'acct-primary',
        chat_id: -100100002,
        message_id: 2048,
        file_index: 0,
        file_path: '/home/archive/media/acct-primary/release-notes.txt',
        filename: 'release-notes.txt',
        file_extension: 'txt',
        media_type: 'text',
        media_kind: 'document',
        mime_type: 'text/plain',
        file_size: 184,
        downloaded_at: yesterday,
        chat_title: 'Research Digest',
        origin_title: 'Research Digest',
        content_type: 'text/plain',
        preview_kind: 'text',
        access_url: '/sync/media-files/content?preview=1&id=2',
        download_url: '/sync/media-files/content?preview=1&id=2&download=true',
        raw_json: null,
      },
    ];

    const messages = [
      {
        event_seq: 102,
        source: 'telegram',
        account_id: 'acct-primary',
        chat_id: -100100001,
        message_id: 4102,
        topic_id: 0,
        sender_id: 100001,
        sender_name: 'Alice Example',
        sender_username: 'alice_eng',
        sent_at: now,
        edited_at: null,
        ingested_at: now,
        deleted_at: null,
        text: 'Preview archive snapshot ready. Local schema remains at v23 with read-only MCP intact.',
        has_media: true,
        media_kind: 'photo',
        media_count: 1,
        media_files: [media[0]],
        chat_title: 'Engineering Announcements',
        origin_title: 'Engineering Announcements',
        raw_json: null,
      },
      {
        event_seq: 101,
        source: 'telegram',
        account_id: 'acct-primary',
        chat_id: -100100002,
        message_id: 2048,
        topic_id: 0,
        sender_id: 100002,
        sender_name: 'Bob Example',
        sender_username: 'bob_res',
        sent_at: yesterday,
        edited_at: null,
        ingested_at: yesterday,
        deleted_at: null,
        text: 'Weekly sanitized fixture note: offline preview mode serves deterministic in-memory state.',
        has_media: true,
        media_kind: 'document',
        media_count: 1,
        media_files: [media[1]],
        chat_title: 'Research Digest',
        origin_title: 'Research Digest',
        raw_json: null,
      },
    ];

    const operationEvents = [
      {
        id: 1,
        source: 'telegram',
        account_id: 'acct-primary',
        operation: 'backfill_complete',
        status: 'ok',
        subject_type: 'origin',
        subject_id: '-100100001:0',
        error_code: null,
        message: 'Synced 142 messages (sanitized preview fixture)',
        retry_after: null,
        occurred_at: now,
        error: {},
        error_type: null,
        auth_state: 'authorized',
        subject: { origin_id: -100100001, topic_id: 0 },
        subject_label: 'Engineering Announcements',
        raw_json: null,
      },
    ];

    const dailyDelivery = {
      enabled: false,
      account_id: 'acct-primary',
      origin_id: -100100001,
      topic_id: 0,
      source: 'config',
      updated_at: now,
    };

    const dailySchedule = {
      enabled: true,
      time_of_day: '08:00',
      timezone: 'UTC',
      scope: { important_only: false },
      delivery: dailyDelivery,
      system_manager: 'preview',
      installed: false,
      last_installed_at: null,
      last_error: null,
      updated_at: now,
    };

    const dailySummaryJobs = [
      {
        job_id: 'job-preview-1',
        status: 'completed',
        date: '2026-12-27',
        timezone: 'UTC',
        scope: { important_only: false },
        package_run_id: 'pkg-2026-12-27',
        summary_run_id: 'sum-2026-12-27',
        provider: 'codex',
        progress_total: 1,
        progress_current: 1,
        progress_label: 'done',
        progress: {},
        request: {},
        dedupe_key: null,
        worker_id: null,
        lease_until: null,
        heartbeat_at: now,
        attempt: 1,
        retry_at: null,
        retry_count: 0,
        cancel_requested_at: null,
        error: null,
        started_at: yesterday,
        finished_at: now,
        updated_at: now,
      },
    ];

    const dailyPackageRuns = [
      {
        run_id: 'pkg-2026-12-27',
        status: 'completed',
        date: '2026-12-27',
        timezone: 'UTC',
        scope: { important_only: false },
        output_dir: '/home/archive/daily/2026-12-27',
        package_json_path: '/home/archive/daily/2026-12-27/package.json',
        package_md_path: '/home/archive/daily/2026-12-27/package.md',
        origin_count: 2,
        message_count: 24,
        media_count: 2,
        important_origin_count: 1,
        progress_total: 2,
        progress_current: 2,
        progress_label: 'done',
        progress: {},
        error: null,
        started_at: yesterday,
        finished_at: now,
      },
    ];

    const dailySummaryRuns = [
      {
        run_id: 'sum-2026-12-27',
        status: 'completed',
        package_run_id: 'pkg-2026-12-27',
        date: '2026-12-27',
        timezone: 'UTC',
        scope: { important_only: false },
        output_dir: '/home/archive/daily/2026-12-27',
        summary_path: '/home/archive/daily/2026-12-27/summary.md',
        provider: 'codex',
        origin_count: 2,
        group_count: 1,
        image_count: 1,
        progress_total: 1,
        progress_current: 1,
        progress_label: 'done',
        progress: {},
        error: null,
        started_at: yesterday,
        finished_at: now,
      },
    ];

    const dailySummaryRecords = [
      {
        summary_id: 'rec-preview-1',
        run_id: 'sum-2026-12-27',
        package_run_id: 'pkg-2026-12-27',
        date: '2026-12-27',
        timezone: 'UTC',
        scope: { important_only: false },
        tags: ['engineering'],
        tags_csv: 'engineering',
        important: true,
        record_type: 'daily_summary',
        provider: 'codex',
        title: 'Sanitized Daily Digest',
        content_preview: 'Archive health steady, zero backfill errors.',
        content_md: 'Sanitized daily digest: archive health steady, zero backfill errors.',
        content_json: null,
        summary_path: '/home/archive/daily/2026-12-27/summary.md',
        origin_count: 2,
        group_count: 1,
        image_count: 1,
        content_length: 66,
        deleted: false,
        deleted_at: null,
        created_at: now,
        updated_at: now,
      },
    ];

    const dailyMessagePoints = [
      {
        point_id: 'pt-preview-1',
        run_id: 'sum-2026-12-27',
        package_run_id: 'pkg-2026-12-27',
        date: '2026-12-27',
        timezone: 'UTC',
        source: 'telegram',
        account_id: 'acct-primary',
        origin_id: -100100001,
        topic_id: 0,
        origin_title: 'Engineering Announcements',
        message_id: 4102,
        occurred_at: now,
        tags: ['engineering'],
        tags_csv: 'engineering',
        content: 'Schema v23 and read-only MCP endpoints verified.',
        telegram_deeplink: null,
        permalink: null,
        importance_score: 4,
        importance_reason: 'Contract baseline note',
        origin_important: true,
        source_refs: ['telegram:acct-primary:-100100001:4102'],
        provider: 'codex',
        run_status: 'completed',
        job_status: 'completed',
        created_at: now,
        updated_at: now,
      },
    ];

    return {
      accounts,
      origins,
      policies,
      participants,
      cursors,
      media,
      messages,
      operationEvents,
      dailySchedule,
      dailyDelivery,
      dailySummaryJobs,
      dailyPackageRuns,
      dailySummaryRuns,
      dailySummaryRecords,
      dailyMessagePoints,
    };
  }

  const store = isPreviewMode ? createPreviewStore() : null;

  function findOrigin(body) {
    return store.origins.find(
      (o) =>
        o.account_id === body.account_id &&
        o.origin_id === Number(body.origin_id) &&
        (o.topic_id || 0) === Number(body.topic_id || 0)
    );
  }

  function findPolicyIndex(body) {
    return store.policies.findIndex(
      (x) =>
        x.account_id === body.account_id &&
        x.origin_id === Number(body.origin_id) &&
        (x.topic_id || 0) === Number(body.topic_id || 0)
    );
  }

  function filterByAccount(items, url) {
    const accountId = (url.searchParams.get('account_id') || '').trim();
    return accountId ? items.filter((item) => item.account_id === accountId) : items;
  }

  async function previewApi(path, options = {}) {
    const url = new URL(path, window.location.origin);
    const p = url.pathname;
    const method = (options.method || 'GET').toUpperCase();
    const body = options.body ? JSON.parse(options.body) : {};
    const route = `${method} ${p}`;

    switch (route) {
      case 'GET /manage/api-manifest':
        return {
          name: 'tele-mess-core',
          contract_version: '2026-12-18.1',
          contract_hash: '42c5c1037d6d8994',
          openapi_url: '/openapi.json',
          markdown_url: '/docs/api.md',
          agent_doc: 'AGENT.md',
          endpoints: [],
          schemas: {},
        };
      case 'GET /sync/state':
        return {
          database_id: 'preview-sanitized-db',
          schema_version: 23,
          message_count: store.messages.length,
          last_event_seq: 102,
          operation_error_count: 0,
          media_download_pending: 0,
          media_download_failed: 0,
          server_time: '2026-12-28T09:00:00Z',
        };
      case 'GET /manage/accounts':
        return { items: store.accounts };
      case 'GET /manage/origins': {
        const showArchived = url.searchParams.get('include_archived') === 'true';
        return { items: filterByAccount(store.origins, url).filter((o) => showArchived || !o.archived_at) };
      }
      case 'GET /manage/backup-policies':
        return { items: filterByAccount(store.policies, url) };
      case 'GET /manage/participants':
        return { items: filterByAccount(store.participants, url) };
      case 'GET /manage/capture-cursors':
        return { items: filterByAccount(store.cursors, url) };
      case 'GET /manage/operation-events':
        return { items: filterByAccount(store.operationEvents, url) };
      case 'GET /sync/media-files':
        return { items: store.media };
      case 'GET /sync/messages':
        return { items: store.messages, next_cursor: 0, has_more: false };
      case 'GET /manage/daily-package-schedule':
        return { item: store.dailySchedule };
      case 'GET /manage/daily-summary-delivery':
        return { item: store.dailyDelivery };
      case 'GET /manage/daily-summary-jobs':
        return { items: store.dailySummaryJobs };
      case 'GET /manage/daily-package-runs':
        return { items: store.dailyPackageRuns };
      case 'GET /manage/daily-summary-runs':
        return { items: store.dailySummaryRuns };
      case 'GET /manage/daily-summary-records': {
        const showDeleted = url.searchParams.get('include_deleted') === 'true';
        return { items: store.dailySummaryRecords.filter((r) => showDeleted || !r.deleted) };
      }
      case 'GET /manage/daily-message-points': {
        const date = (url.searchParams.get('date') || '').trim();
        const accountId = (url.searchParams.get('account_id') || '').trim();
        const importanceMinRaw = (url.searchParams.get('importance_min') || '').trim();
        const importanceMin = importanceMinRaw ? Number(importanceMinRaw) : null;
        const originImportantRaw = (url.searchParams.get('origin_important') || '').trim().toLowerCase();
        const originImportant =
          originImportantRaw === 'true' || originImportantRaw === '1'
            ? true
            : originImportantRaw === 'false' || originImportantRaw === '0'
              ? false
              : null;
        const query = (url.searchParams.get('q') || '').trim().toLowerCase();
        const requiredTags = [...url.searchParams.getAll('tag'), ...url.searchParams.getAll('tags')]
          .flatMap((v) => String(v || '').split(','))
          .map((t) => t.trim().toLowerCase())
          .filter(Boolean);
        const limitRaw = (url.searchParams.get('limit') || '').trim();
        const limit = limitRaw ? Number.parseInt(limitRaw, 10) : null;

        let items = store.dailyMessagePoints.filter((pt) => {
          if (date && pt.date !== date) return false;
          if (accountId && pt.account_id !== accountId) return false;
          if (importanceMin !== null && Number.isFinite(importanceMin) && Number(pt.importance_score) < importanceMin) {
            return false;
          }
          if (originImportant !== null && Boolean(pt.origin_important) !== originImportant) return false;
          if (requiredTags.length) {
            const ptTags = new Set(
              (Array.isArray(pt.tags) ? pt.tags : String(pt.tags_csv || '').split(','))
                .map((t) => String(t).trim().toLowerCase())
                .filter(Boolean)
            );
            if (!requiredTags.every((t) => ptTags.has(t))) return false;
          }
          if (
            query &&
            ![pt.content, pt.origin_title, pt.importance_reason].some((v) =>
              String(v || '').toLowerCase().includes(query)
            )
          ) {
            return false;
          }
          return true;
        });
        if (limit !== null && Number.isFinite(limit) && limit >= 0) {
          items = items.slice(0, limit);
        }
        return { items };
      }

      case 'PATCH /manage/origins/important': {
        const target = findOrigin(body);
        if (!target) throw new Error('Origin not found in preview fixtures');
        target.important = Boolean(body.important);
        target.updated_at = '2026-12-28T09:05:00Z';
        return { item: target };
      }
      case 'PATCH /manage/origins/archive': {
        const target = findOrigin(body);
        if (!target) throw new Error('Origin not found in preview fixtures');
        target.archived_at = body.archived ? '2026-12-28T09:05:00Z' : null;
        target.policy_source = body.archived ? 'archived' : target.backup_policy ? 'self' : 'none';
        return { item: target };
      }
      case 'PATCH /manage/backup-policies': {
        const idx = findPolicyIndex(body);
        const updated = {
          source: 'telegram',
          ...(idx >= 0 ? store.policies[idx] : {}),
          ...body,
          origin_id: Number(body.origin_id),
          topic_id: Number(body.topic_id || 0),
          updated_at: '2026-12-28T09:05:00Z',
        };
        if (idx >= 0) store.policies[idx] = updated;
        else store.policies.push(updated);
        const origin = findOrigin(body);
        if (origin) {
          origin.backup_policy = { ...updated };
          origin.effective_backup_policy = { ...updated };
          origin.policy_source = origin.archived_at ? 'archived' : 'self';
        }
        return { item: updated };
      }
      case 'DELETE /manage/backup-policies': {
        const idx = findPolicyIndex(body);
        if (idx >= 0) store.policies.splice(idx, 1);
        const origin = findOrigin(body);
        const source = body.source || 'telegram';
        const originId = Number(body.origin_id);
        const topicId = Number(body.topic_id || 0);
        if (origin) {
          origin.backup_policy = null;
          origin.effective_backup_policy = {
            source: origin.source || source,
            account_id: origin.account_id,
            origin_id: origin.origin_id,
            topic_id: origin.topic_id || 0,
            enabled: false,
            capture_text: true,
            capture_media_metadata: true,
            download_media: false,
            download_stickers: false,
            tags: '',
            updated_at: '2026-12-28T09:05:00Z',
          };
          origin.policy_source = origin.archived_at ? 'archived' : 'none';
        }
        return {
          item: {
            deleted_rows: idx >= 0 ? 1 : 0,
            source,
            account_id: body.account_id || '',
            origin_id: originId,
            topic_id: topicId,
          },
        };
      }
      case 'PATCH /manage/daily-package-schedule': {
        store.dailySchedule = { ...store.dailySchedule, ...body, updated_at: '2026-12-28T09:05:00Z' };
        return { item: store.dailySchedule };
      }
      case 'PATCH /manage/daily-summary-delivery': {
        store.dailyDelivery = { ...store.dailyDelivery, ...body, source: 'database', updated_at: '2026-12-28T09:05:00Z' };
        store.dailySchedule.delivery = store.dailyDelivery;
        return { item: store.dailyDelivery };
      }
      case 'PATCH /manage/daily-summary-records':
      case 'DELETE /manage/daily-summary-records': {
        const deleted = method === 'DELETE' ? true : Boolean(body.deleted);
        const summaryIds = Array.isArray(body.summary_ids) ? body.summary_ids.map(String) : [];
        const ids = new Set(summaryIds);
        let changed = 0;
        for (const rec of store.dailySummaryRecords) {
          if (ids.has(rec.summary_id) && Boolean(rec.deleted) !== deleted) {
            rec.deleted = deleted;
            rec.deleted_at = deleted ? '2026-12-28T09:05:00Z' : null;
            rec.updated_at = '2026-12-28T09:05:00Z';
            changed += 1;
          }
        }
        return {
          item: {
            summary_ids: summaryIds,
            deleted,
            changed_rows: changed,
          },
        };
      }
      default:
        if (method === 'GET') throw new Error(`Unhandled preview GET route: ${p}`);
        throw new Error(`400 Disabled in offline preview mode: ${method} ${p}`);
    }
  }

  function previewMediaResponse(item) {
    if ((item?.mime_type || '').startsWith('image/')) {
      const svg =
        '<svg xmlns="http://www.w3.org/2000/svg" width="480" height="200" viewBox="0 0 480 200">' +
        '<rect width="480" height="200" fill="#f3f4f6" rx="8"/>' +
        '<text x="24" y="92" fill="#1f2937" font-family="sans-serif" font-size="16" font-weight="600">Preview Media Fixture</text>' +
        '<text x="24" y="122" fill="#6b7280" font-family="monospace" font-size="12">Sanitized offline SVG (zero network fetch)</text>' +
        '</svg>';
      return new Response(new Blob([svg], { type: 'image/svg+xml' }), {
        status: 200,
        headers: { 'Content-Type': 'image/svg+xml' },
      });
    }
    const txt =
      'Sanitized offline preview fixture.\n' +
      'Source: /home/archive/media/acct-primary/release-notes.txt\n' +
      'No backend request was made.\n';
    return new Response(new Blob([txt], { type: 'text/plain' }), {
      status: 200,
      headers: { 'Content-Type': 'text/plain' },
    });
  }

  window.__TELE_MESS_PREVIEW__ = {
    enabled: isPreviewMode,
    api: previewApi,
    mediaResponse: previewMediaResponse,
  };
})();
