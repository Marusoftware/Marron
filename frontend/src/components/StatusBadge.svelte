<script>
  export let status = 'unknown';

  $: tone = ({
    active: 'bg-emerald-50 text-emerald-700 ring-emerald-200',
    healthy: 'bg-emerald-50 text-emerald-700 ring-emerald-200',
    succeeded: 'bg-emerald-50 text-emerald-700 ring-emerald-200',
    verified: 'bg-emerald-50 text-emerald-700 ring-emerald-200',
    failed: 'bg-rose-50 text-rose-700 ring-rose-200',
    verification_failed: 'bg-rose-50 text-rose-700 ring-rose-200',
    partially_applied: 'bg-amber-50 text-amber-800 ring-amber-200',
    approval_required: 'bg-amber-50 text-amber-800 ring-amber-200',
    maintenance: 'bg-violet-50 text-violet-700 ring-violet-200',
    human_work: 'bg-sky-50 text-sky-700 ring-sky-200'
  })[status] || 'bg-slate-100 text-slate-600 ring-slate-200';

  $: label = ({
    approval_required: '承認待ち',
    partially_applied: '一部適用',
    verification_failed: '検証失敗',
    rolled_back: 'Rollback済み',
    stale: '再Preview必要',
    applying: '適用中',
    previewed: 'Preview済み',
    approved: '承認済み',
    maintenance: 'メンテナンス',
    human_work: '人作業中'
  })[status] || status;
</script>

<span class={`inline-flex items-center rounded-full px-2.5 py-1 text-xs font-semibold ring-1 ring-inset ${tone}`}>
  {label}
</span>
