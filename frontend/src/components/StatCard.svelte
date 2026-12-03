<script>
  export let label = '';
  export let value = '—';
  export let hint = '';
  export let icon = '◌';
</script>

<section class="stat-card">
  <div class="stat-icon">{icon}</div>
  <div class="min-w-0">
    <p class="stat-label">{label}</p>
    <p class="stat-value">{value}</p>
    {#if hint}<p class="stat-hint">{hint}</p>{/if}
  </div>
</section>
