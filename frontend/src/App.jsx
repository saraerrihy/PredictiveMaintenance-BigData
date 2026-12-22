import { useCallback, useEffect, useMemo, useState } from 'react'
import {
  Area, AreaChart, CartesianGrid, Line, LineChart, ResponsiveContainer,
  Tooltip, XAxis, YAxis,
} from 'recharts'

const number = new Intl.NumberFormat('fr-FR')
const percent = new Intl.NumberFormat('fr-FR', { style: 'percent', maximumFractionDigits: 1 })
const seriesColors = ['#3895ff', '#ff9d43', '#39d99a']
const navItems = [
  { id: 'overview', label: 'Vue générale', icon: 'overview' },
  { id: 'analytics', label: 'Analyses', icon: 'analytics' },
  { id: 'lakehouse', label: 'Lakehouse', icon: 'database' },
  { id: 'alerts', label: 'Alertes', icon: 'alerts' },
  { id: 'reports', label: 'Rapports', icon: 'reports' },
  { id: 'settings', label: 'Paramètres', icon: 'settings' },
]

const ALERT_STATUS_LABELS = { new: 'À traiter', acknowledged: 'Acquittée', resolved: 'Résolue' }

function alertKey(row) {
  return `${row.timestamp || 'sans-horodatage'}|${row.top_sensor || ''}|${Number(row.anomaly_score).toFixed(6)}`
}

async function readApiJson(response) {
  const raw = await response.text()
  if (!raw.trim()) {
    throw new Error(`L’API a renvoyé une réponse vide (HTTP ${response.status}). Vérifiez que le backend est démarré.`)
  }
  try {
    return JSON.parse(raw)
  } catch {
    const excerpt = raw.replace(/\s+/g, ' ').slice(0, 160)
    throw new Error(`Réponse API invalide (HTTP ${response.status}) : ${excerpt}`)
  }
}

function getAlertStatus(row, statuses) {
  const status = statuses?.[alertKey(row)] || row.status
  return ALERT_STATUS_LABELS[status] ? status : 'new'
}

function Icon({ name, size = 18 }) {
  const common = { fill: 'none', stroke: 'currentColor', strokeWidth: 1.8, strokeLinecap: 'round', strokeLinejoin: 'round' }
  const shapes = {
    overview: <><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></>,
    analytics: <><path d="M3 3v18h18"/><path d="m7 14 4-4 3 3 6-7"/><path d="M17 6h3v3"/></>,
    alerts: <><path d="M18 8a6 6 0 0 0-12 0c0 7-3 7-3 9h18c0-2-3-2-3-9"/><path d="M10 21h4"/></>,
    reports: <><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6M8 13h8M8 17h8"/></>,
    settings: <><circle cx="12" cy="12" r="3"/><path d="M19 13a7 7 0 0 0 0-2l2-1-2-4-2 1a7 7 0 0 0-2-1l-.3-2h-4L10 6a7 7 0 0 0-2 1L6 6 4 10l2 1a7 7 0 0 0 0 2l-2 1 2 4 2-1a7 7 0 0 0 2 1l.3 2h4l.3-2a7 7 0 0 0 2-1l2 1 2-4z"/></>,
    machine: <><rect x="4" y="7" width="10" height="13" rx="2"/><path d="M7 7V4h5l2 3M7 11h4M7 15h4M17 9h3l1 3v5h-4zM17 12h4M6 20v2m7-2v2m6-3v2"/></>,
    sensor: <><path d="M12 3v18M5 8a10 10 0 0 0 0 8M19 8a10 10 0 0 1 0 8M8 10a5 5 0 0 0 0 4m8-4a5 5 0 0 1 0 4"/></>,
    anomaly: <><path d="m12 3 10 18H2L12 3z"/><path d="M12 9v5m0 3h.01"/></>,
    clock: <><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></>,
    factory: <><path d="M3 21V10l6 3V9l6 4V6l6 3v12z"/><path d="M7 17h2m3 0h2m3 0h2M6 6h3V3H6z"/></>,
    download: <><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><path d="m7 10 5 5 5-5M12 15V3"/></>,
    database: <><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.66 4.03 3 9 3s9-1.34 9-3V5"/><path d="M3 12c0 1.66 4.03 3 9 3s9-1.34 9-3"/></>,
  }
  return <svg width={size} height={size} viewBox="0 0 24 24" aria-hidden="true" {...common}>{shapes[name] || shapes.overview}</svg>
}

function fmtNum(value, digits = 2) {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  return Number(value).toLocaleString('fr-FR', { maximumFractionDigits: digits })
}

function LakehouseView({ gold, quality, predictions, loading, error, onlyAnomalies, onToggleAnomalies, onRefresh }) {
  const gx = quality?.report?.great_expectations
  const layers = gold?.layers || []
  const daily = [...(gold?.daily_metrics || [])].reverse()
  const sensors = gold?.sensor_summary || []
  const predItems = predictions?.items || []
  const meta = predictions?.metadata

  return <div className="page-stack">
    <section className="panel settings-card">
      <PanelHeading
        eyebrow="DELTA LAKE & SPARK SQL"
        title="Couches analytiques Gold"
        action={<button className="button-secondary" onClick={onRefresh}>{loading ? 'Chargement…' : 'Actualiser'}</button>}
      />
      {error && <p className="model-disclaimer">{error}</p>}
      <div className="model-metadata">
        {layers.map((layer) => (
          <div key={layer.name}>
            <span>{layer.name}</span>
            <strong>{layer.available ? `v${layer.version ?? 0} · ${number.format(layer.row_count)} lignes` : 'Non générée'}</strong>
          </div>
        ))}
      </div>
      {!gold?.available && <p className="model-disclaimer">Aucune table Gold Delta n’a encore été détectée. Exécutez l’ETL Spark (ou le DAG Airflow) pour générer Bronze, Silver et Gold.</p>}
    </section>

    {daily.length > 0 && <section className="panel trend-panel">
      <PanelHeading eyebrow="VOLUME JOURNALIER" title="Événements agrégés dans Gold" action={<span className="panel-meta">{number.format(daily.length)} jour(s)</span>}/>
      <div style={{ width: '100%', height: 220 }}>
        <ResponsiveContainer>
          <AreaChart data={daily}>
            <CartesianGrid strokeDasharray="3 3" stroke="rgba(148,163,184,0.16)"/>
            <XAxis dataKey="event_date" tick={{ fill: '#94a3b8', fontSize: 11 }}/>
            <YAxis tick={{ fill: '#94a3b8', fontSize: 11 }}/>
            <Tooltip />
            <Area type="monotone" dataKey="record_count" name="Mesures" stroke="#3895ff" fill="rgba(56,149,255,0.22)" />
          </AreaChart>
        </ResponsiveContainer>
      </div>
    </section>}

    <section className="panel settings-card">
      <PanelHeading
        eyebrow="GREAT EXPECTATIONS"
        title="Qualité des données ETL"
        action={<span className={`status-pill ${quality?.available ? (gx?.success ? 'status-acknowledged' : 'status-new') : 'status-new'}`}>{quality?.available ? (gx?.success ? 'Validée' : 'Échec') : 'En attente'}</span>}
      />
      {!quality?.available ? <p className="model-disclaimer">Aucun rapport quality.json trouvé. Lancez l’ETL Spark pour exécuter les attentes Great Expectations.</p> : <>
        <div className="model-metadata">
          <div><span>Source</span><strong>{quality.report?.source || '—'}</strong></div>
          <div><span>Lignes valides</span><strong>{number.format(quality.report?.valid_rows || 0)}</strong></div>
          <div><span>Timestamps invalides</span><strong>{number.format(quality.report?.invalid_timestamp_rows || 0)}</strong></div>
          <div><span>Doublons retirés</span><strong>{number.format(quality.report?.duplicate_rows_removed || 0)}</strong></div>
        </div>
        <div className="table-scroll">
          <table className="data-table">
            <thead><tr><th>Attente</th><th>Statut</th><th>Lignes</th><th>Anomalies</th></tr></thead>
            <tbody>
              {(gx?.expectations || []).map((check) => (
                <tr key={check.name}>
                  <td>{check.name}</td>
                  <td><span className={`status-pill ${check.success ? 'status-acknowledged' : 'status-new'}`}>{check.success ? 'OK' : 'Échec'}</span></td>
                  <td>{check.element_count != null ? number.format(check.element_count) : '—'}</td>
                  <td>{check.unexpected_count != null ? number.format(check.unexpected_count) : '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </>}
    </section>

    {sensors.length > 0 && <section className="panel settings-card">
      <PanelHeading eyebrow="PROFIL STATISTIQUE SPARK SQL" title="Synthèse par capteur (Gold)"/>
      <div className="table-scroll">
        <table className="data-table">
          <thead><tr><th>Capteur</th><th>Valides</th><th>Manquants</th><th>Moyenne</th><th>P50</th><th>P95</th><th>P99</th><th>Min / Max</th></tr></thead>
          <tbody>
            {sensors.map((row) => (
              <tr key={row.sensor_name}>
                <td><strong>{String(row.sensor_name || '').replaceAll('_', ' ')}</strong></td>
                <td>{number.format(row.valid_count || 0)}</td>
                <td>{percent.format(Number(row.null_rate || 0))}</td>
                <td>{fmtNum(row.mean_value)}</td>
                <td>{fmtNum(row.p50_value)}</td>
                <td>{fmtNum(row.p95_value)}</td>
                <td>{fmtNum(row.p99_value)}</td>
                <td>{fmtNum(row.min_value)} / {fmtNum(row.max_value)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>}

    <section className="panel settings-card">
      <PanelHeading
        eyebrow="SPARK MLLIB + MLFLOW"
        title="Scores d’anomalie KMeans"
        action={<button className={`refresh-toggle ${onlyAnomalies ? 'enabled' : ''}`} onClick={onToggleAnomalies}>{onlyAnomalies ? 'Anomalies seules' : 'Toutes les lignes'}</button>}
      />
      {!predictions?.available ? <p className="model-disclaimer">Aucune prédiction Spark MLlib disponible. Lancez le module Spark MLlib (via Airflow ou CLI) pour générer la table Delta de scores.</p> : <>
        <div className="model-metadata">
          <div><span>Clusters (k)</span><strong>{meta?.k ?? '—'}</strong></div>
          <div><span>Seuil distance</span><strong>{fmtNum(meta?.anomaly_score_threshold, 4)}</strong></div>
          <div><span>Anomalies scorées</span><strong>{number.format(predictions.anomaly_count || 0)}</strong></div>
          <div><span>Taux validation</span><strong>{meta?.validation_anomaly_rate != null ? percent.format(meta.validation_anomaly_rate) : '—'}</strong></div>
        </div>
        <p className="model-disclaimer">Score basé sur la distance aux centroïdes KMeans (non supervisé) — ne représente pas une probabilité de panne future.</p>
        <div className="table-scroll">
          <table className="data-table">
            <thead><tr><th>Horodatage</th><th>Cluster</th><th>Score distance</th><th>Statut</th></tr></thead>
            <tbody>
              {predItems.map((row, idx) => (
                <tr key={row.event_id || idx}>
                  <td>{row.timestamp ? new Date(row.timestamp).toLocaleString('fr-FR') : '—'}</td>
                  <td>{row.cluster ?? '—'}</td>
                  <td>{fmtNum(row.anomaly_score, 4)}</td>
                  <td><span className={`status-pill ${row.anomaly === 1 ? 'status-new' : 'status-acknowledged'}`}>{row.anomaly === 1 ? 'Atypique' : 'Normal'}</span></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </>}
    </section>
  </div>
}

function PanelHeading({ eyebrow, title, action }) {
  return <div className="panel-heading"><div><div className="section-kicker">{eyebrow}</div><h2>{title}</h2></div>{action}</div>
}

function TimestampQualityCard({ quality }) {
  return <section className="panel settings-card"><PanelHeading eyebrow="CONTINUITÉ DU SIGNAL" title="Qualité temporelle"/><div className="model-metadata"><div><span>Horodatages valides</span><strong>{number.format(quality.valid_timestamps)}</strong></div><div><span>Intervalle médian</span><strong>{quality.median_interval_seconds == null ? '—' : `${number.format(quality.median_interval_seconds)} s`}</strong></div><div><span>Timestamps dupliqués</span><strong>{number.format(quality.duplicate_timestamps)}</strong></div><div><span>Coupures détectées</span><strong>{number.format(quality.gap_count)}</strong></div><div><span>Mesures manquantes estimées</span><strong>{number.format(quality.estimated_missing_intervals)}</strong></div></div><p className="model-disclaimer">Les coupures sont estimées à partir de l’intervalle médian observé dans l’échantillon analysé.</p></section>
}

function SensorTrend({ rows, sensors, title = 'Tendances des capteurs' }) {
  return <section className="panel trend-panel">
    <PanelHeading eyebrow="TÉLÉMÉTRIE EN DIRECT" title={title} action={<span className="panel-meta">{number.format(rows?.length || 0)} points</span>} />
    <div className="legend-row">{sensors.map((name, index) => <span key={name}><i style={{ background: seriesColors[index % seriesColors.length] }} />{name.replaceAll('_', ' ')}</span>)}</div>
    <div className="trend-chart">{rows?.length ? <ResponsiveContainer width="100%" height="100%"><LineChart data={rows} margin={{ top: 9, right: 10, bottom: 0, left: -18 }}>
      <CartesianGrid stroke="#202d40" strokeDasharray="3 5" vertical={false} />
      <XAxis dataKey="timestamp" tickFormatter={(value) => value?.slice(11, 16) || ''} minTickGap={44} tick={{ fill: '#7f91a8', fontSize: 10 }} axisLine={{ stroke: '#344258' }} tickLine={false} />
      {sensors.map((name) => <YAxis key={name} yAxisId={name} hide domain={['auto', 'auto']} />)}
      <Tooltip labelFormatter={(value) => value || 'Horodatage'} contentStyle={{ background: '#111b2a', border: '1px solid #29364a', borderRadius: 8, color: '#e4ebf5' }} />
      {sensors.map((name, index) => <Line key={name} yAxisId={name} type="monotone" dataKey={name} name={name.replaceAll('_', ' ')} stroke={seriesColors[index % seriesColors.length]} strokeWidth={1.8} dot={(point) => point.payload?.anomaly ? <circle cx={point.cx} cy={point.cy} r={3.2} fill="#ff5e68" stroke="#111b2a" strokeWidth={1.5} /> : null} activeDot={{ r: 4 }} connectNulls />)}
    </LineChart></ResponsiveContainer> : <div className="empty-state">Aucune mesure disponible.</div>}</div>
  </section>
}

function SensorPicker({ sensors, selected, onToggle }) {
  return <section className="panel sensor-picker"><div className="sensor-picker-heading"><div><div className="section-kicker">PERSONNALISATION</div><h2>Signaux affiches</h2></div><span className="panel-meta">{selected.length} / 3 selectionnes</span></div><div className="sensor-picker-list">{sensors.map((name) => <button type="button" key={name} className={`sensor-choice ${selected.includes(name) ? 'selected' : ''}`} aria-pressed={selected.includes(name)} disabled={!selected.includes(name) && selected.length >= 3} onClick={() => onToggle(name)}>{name.replaceAll('_', ' ')}</button>)}</div></section>
}

function QualityTable({ data, onExport }) {
  return <section className="panel quality-panel"><PanelHeading eyebrow="INTÉGRITÉ DES DONNÉES" title="État des capteurs" action={<button className="button-secondary" onClick={onExport}><Icon name="download" size={14}/> Exporter CSV</button>} />
    <div className="table-scroll"><table><thead><tr><th>CAPTEUR</th><th>ANOMALIES</th><th>DERNIÈRE VALEUR</th><th>MIN.</th><th>MÉDIANE</th><th>MAX.</th><th>MANQUANT</th></tr></thead><tbody>
      {data.sensors.map((name) => { const item = data.sensor_summary?.[name]; return <tr key={name}><td><span className="sensor-name"><i />{name.replaceAll('_', ' ')}</span></td><td>{(data.anomalies || []).filter((row) => row.top_sensor === name).length}</td><td>{item?.latest == null ? '—' : Number(item.latest).toLocaleString('fr-FR', { maximumFractionDigits: 3 })}</td><td>{item?.min == null ? '—' : Number(item.min).toLocaleString('fr-FR', { maximumFractionDigits: 3 })}</td><td>{item?.median == null ? '—' : Number(item.median).toLocaleString('fr-FR', { maximumFractionDigits: 3 })}</td><td>{item?.max == null ? '—' : Number(item.max).toLocaleString('fr-FR', { maximumFractionDigits: 3 })}</td><td className={item?.missing_rate > 0.05 ? 'text-warning' : ''}>{item ? percent.format(item.missing_rate) : '—'}</td></tr> })}
    </tbody></table></div>
  </section>
}

function RecentAlerts({ anomalies, onViewAll, onSelect, statuses }) {
  return <section className="panel alerts-panel"><PanelHeading eyebrow="À SURVEILLER" title="Alertes récentes" action={<button className="text-button" onClick={onViewAll}>Tout voir <span>→</span></button>} />
    {anomalies.length ? <div className="alerts-list">{anomalies.slice(0, 4).map((row, index) => { const status = getAlertStatus(row, statuses); return <button type="button" className="alert-row" key={alertKey(row)} onClick={() => onSelect(row)}><span className={`alert-mark ${row.severity === 'critical' ? 'danger' : row.severity === 'warning' ? 'warning' : 'normal'}`}><Icon name="anomaly" size={14} /></span><div className="alert-copy"><strong>{row.top_sensor ? 'Écart sur ' + row.top_sensor.replaceAll('_', ' ') : 'Mesure inhabituelle détectée'}</strong><span>{SEVERITY_LABELS[row.severity] || SEVERITY_LABELS.info} - {row.timestamp || 'Horodatage indisponible'}</span></div><span className={`status-pill status-${status}`}>{ALERT_STATUS_LABELS[status]}</span></button> })}</div> : <div className="empty-state">Aucune anomalie détectée.</div>}
  </section>
}
function AnomalyTable({ data, rows, total, loading, query, setQuery, minScore, setMinScore, maxScore, page, setPage, pageSize, setPageSize, pageCount, onExport, onSelect, statuses, onStatusChange, onBulkStatusChange, statusFilter, setStatusFilter, severityFilter, setSeverityFilter, sortBy, setSortBy, exportLoading }) {
  return <section className="panel anomaly-panel"><PanelHeading eyebrow="DÉTECTION NON SUPERVISÉE" title="Mesures à examiner" action={<button className="button-secondary" onClick={onExport} disabled={!total || exportLoading}><Icon name="download" size={15} /> {exportLoading ? 'Export en cours...' : 'Exporter CSV'} ({number.format(total)})</button>} />
    <div className="filter-row"><label className="search-field"><span>Recherche</span><input type="search" value={query} onChange={(event) => { setQuery(event.target.value); setPage(0) }} placeholder="Horodatage ou valeur de capteur" /></label><label className="score-field"><span>Score minimum <b>{Number(minScore).toFixed(4)}</b></span><input type="range" min="0" max={maxScore || 1} step={maxScore / 1000 || 0.001} value={Math.min(minScore, maxScore || 1)} onChange={(event) => { setMinScore(Number(event.target.value)); setPage(0) }} /></label><label className="status-filter"><span>Statut</span><select value={statusFilter} onChange={(event) => { setStatusFilter(event.target.value); setPage(0) }}><option value="all">Tous</option><option value="new">À traiter</option><option value="acknowledged">Acquittées</option><option value="resolved">Résolues</option></select></label><label className="status-filter"><span>Priorité</span><select value={severityFilter} onChange={(event) => { setSeverityFilter(event.target.value); setPage(0) }}><option value="all">Toutes</option><option value="critical">Critique</option><option value="warning">Avertissement</option><option value="info">Info</option></select></label><label className="status-filter"><span>Trier par</span><select value={sortBy} onChange={(event) => { setSortBy(event.target.value); setPage(0) }}><option value="score">Score</option><option value="newest">Plus récentes</option><option value="severity">Gravité</option></select></label><span className="panel-meta">{loading ? "Chargement..." : `${number.format(total)} résultats`}</span></div>
    <div className="bulk-actions"><span>Actions sur les {rows.length} alertes de cette page</span><button className="button-secondary" disabled={loading || !rows.length} onClick={() => onBulkStatusChange(rows, 'acknowledged')}>Acquitter la page</button><button className="button-secondary" disabled={loading || !rows.length} onClick={() => onBulkStatusChange(rows, 'resolved')}>Resoudre la page</button></div>
    {loading ? <div className="empty-state table-empty">Chargement des alertes...</div> : rows.length ? <div className="table-scroll"><table><thead><tr><th>HORODATAGE</th>{data.sensors.slice(0, 4).map((name) => <th key={name}>{name.replaceAll('_', ' ').toUpperCase()}</th>)}<th>CAPTEUR CLÉ</th><th>PRIORITE</th><th>SCORE</th><th>STATUT</th></tr></thead><tbody>{rows.map((row, index) => { const status = getAlertStatus(row, statuses); return <tr key={alertKey(row)}><td className="timestamp-cell"><button className="row-detail-button" onClick={() => onSelect(row)}>{row.timestamp || '—'}</button></td>{data.sensors.slice(0, 4).map((name) => <td key={name}>{row[name] == null ? '—' : Number(row[name]).toFixed(3)}</td>)}<td>{row.top_sensor ? row.top_sensor.replaceAll('_', ' ') : '—'}</td><td><span className={`severity-pill severity-${row.severity || 'info'}`}>{SEVERITY_LABELS[row.severity] || SEVERITY_LABELS.info}</span></td><td className="score-cell">{Number(row.anomaly_score).toFixed(4)}</td><td><button className={`status-badge status-${status}`} onClick={() => onStatusChange(row, status === 'resolved' ? 'new' : 'resolved')}>{ALERT_STATUS_LABELS[status]}</button></td></tr> })}</tbody></table></div> : <div className="empty-state table-empty">Aucun résultat pour ces filtres.</div>}
    <div className="pagination"><span>{rows.length ? `${page * pageSize + 1}–${Math.min((page + 1) * pageSize, total)} sur ${total}` : '0 résultat'}</span><div><label>Par page <select value={pageSize} onChange={(event) => { setPageSize(Number(event.target.value)); setPage(0) }}><option value={20}>20</option><option value={50}>50</option><option value={100}>100</option></select></label><button onClick={() => setPage((value) => Math.max(value - 1, 0))} disabled={page === 0}>Précédent</button><span>{total ? `Page ${page + 1} / ${pageCount}` : 'Page 0 / 0'}</span><button onClick={() => setPage((value) => Math.min(value + 1, pageCount - 1))} disabled={!total || page >= pageCount - 1}>Suivant</button></div></div>
  </section>
}
function AnomalyDetail({ row, onClose, status, onStatusChange, history, historyLoading }) {
  const deviations = row.sensor_deviations || []
  const maxDeviation = Math.max(...deviations.map((item) => Number(item.deviation_score) || 0), 1)
  return <div className="modal-backdrop" onMouseDown={(event) => { if (event.target === event.currentTarget) onClose() }}>
    <section className="detail-modal" role="dialog" aria-modal="true" aria-labelledby="detail-title"><header className="detail-header"><div><div className="section-kicker">DÉTAIL DE L’ANOMALIE</div><h2 id="detail-title">Mesure à examiner</h2></div><button className="modal-close" onClick={onClose} autoFocus aria-label="Fermer">×</button></header>
      <div className="detail-summary"><span className="detail-alert-icon"><Icon name="anomaly" size={18}/></span><div><strong>{row.top_sensor ? row.top_sensor.replaceAll('_', ' ') : 'Signal inhabituel'}</strong><small>{row.timestamp || 'Horodatage indisponible'}</small></div><span className={`severity-pill severity-${row.severity || 'info'}`}>{SEVERITY_LABELS[row.severity] || SEVERITY_LABELS.info}</span><div className="detail-score"><small>Score Isolation Forest</small><strong>{Number(row.anomaly_score).toFixed(4)}</strong></div></div>
      <div className="detail-section-title">Signaux les plus atypiques <span>3 maximum</span></div>
      {deviations.length ? <div className="deviation-list">{deviations.map((item) => <article className="deviation-item" key={item.sensor}><div className="deviation-heading"><strong>{item.sensor.replaceAll('_', ' ')}</strong><b>{Number(item.deviation_score).toFixed(2)}×</b></div><div className="deviation-track"><i style={{ width: `${Math.min(Number(item.deviation_score) / maxDeviation * 100, 100)}%` }}/></div><div className="deviation-values"><span>Mesuré <strong>{item.value == null ? '—' : Number(item.value).toLocaleString('fr-FR', { maximumFractionDigits: 4 })}</strong></span><span>Médiane <strong>{item.baseline == null ? '—' : Number(item.baseline).toLocaleString('fr-FR', { maximumFractionDigits: 4 })}</strong></span></div></article>)}</div> : <div className="empty-state">Aucun écart capteur calculable.</div>}
      <div className="detail-section-title">Historique des statuts <span>{history.length} changements</span></div>
      {historyLoading ? <div className="empty-state">Chargement de l historique...</div> : history.length ? <div className="history-list">{history.map((entry) => <div className="history-entry" key={entry.history_id}><span className={`status-pill status-${entry.status}`}>{ALERT_STATUS_LABELS[entry.status]}</span><span>{ALERT_STATUS_LABELS[entry.previous_status]} -&gt; {ALERT_STATUS_LABELS[entry.status]}</span><time>{new Date(entry.updated_at).toLocaleString('fr-FR')}</time></div>)}</div> : <div className="empty-state history-empty">Aucun changement de statut enregistre.</div>}
      <p className="detail-note">L’écart est calculé par rapport à la médiane et à la dispersion habituelle du capteur dans l’échantillon. C’est un indice descriptif, pas une cause confirmée ni une probabilité de panne.</p>
      <div className="detail-actions"><button className="button-secondary" onClick={() => onStatusChange(row, status === 'new' ? 'acknowledged' : 'new')}>{status === 'new' ? 'Acquitter' : 'Réouvrir'}</button><button className="button-primary" onClick={() => onStatusChange(row, status === 'resolved' ? 'new' : 'resolved')}>{status === 'resolved' ? 'Réouvrir l’alerte' : 'Marquer comme résolue'}</button></div>
      <div className="detail-current-status">Statut actuel : <strong>{ALERT_STATUS_LABELS[status]}</strong></div>
    </section>
  </div>
}
function App() {
  const [data, setData] = useState(null)
  const [dashboardSource, setDashboardSource] = useState(() => {
    try {
      const saved = window.localStorage.getItem('predictive-maintenance.source')
      return ['csv', 'kafka'].includes(saved) ? saved : 'csv'
    } catch { return 'csv' }
  })
  const [limit, setLimit] = useState(() => {
    try {
      const saved = Number(window.localStorage.getItem('predictive-maintenance.limit'))
      return [10000, 30000, 60000, 100000].includes(saved) ? saved : 30000
    } catch { return 30000 }
  })
  const [windowHours, setWindowHours] = useState(() => {
    try {
      const saved = Number(window.localStorage.getItem('predictive-maintenance.window-hours'))
      return [0, 1, 6, 24, 168, 720].includes(saved) ? saved : 0
    } catch { return 0 }
  })
  const [activeView, setActiveView] = useState('overview')
  const [selectedSensorNames, setSelectedSensorNames] = useState(() => {
    try {
      const saved = JSON.parse(window.localStorage.getItem('predictive-maintenance.sensors') || '[]')
      return Array.isArray(saved) ? saved.filter((name) => typeof name === 'string') : []
    } catch { return [] }
  })
  const [anomalyQuery, setAnomalyQuery] = useState(() => {
    try { return window.localStorage.getItem('predictive-maintenance.alert-query') || '' } catch { return '' }
  })
  const [minAnomalyScore, setMinAnomalyScore] = useState(() => {
    try {
      const saved = Number(window.localStorage.getItem('predictive-maintenance.alert-min-score'))
      return Number.isFinite(saved) && saved >= 0 ? saved : 0
    } catch { return 0 }
  })
  const [anomalyPage, setAnomalyPage] = useState(0)
  const [alertPageSize, setAlertPageSize] = useState(() => {
    try {
      const saved = Number(window.localStorage.getItem('predictive-maintenance.alert-page-size'))
      return [20, 50, 100].includes(saved) ? saved : 20
    } catch { return 20 }
  })
  const [error, setError] = useState('')
  const [apiHealth, setApiHealth] = useState('checking')
  const [loading, setLoading] = useState(true)
  const [autoRefresh, setAutoRefresh] = useState(() => {
    try { return window.localStorage.getItem('predictive-maintenance.auto-refresh') !== 'false' } catch { return true }
  })
  const [refreshSeconds, setRefreshSeconds] = useState(() => {
    try {
      const saved = Number(window.localStorage.getItem('predictive-maintenance.refresh-seconds'))
      return [30, 60, 300].includes(saved) ? saved : 60
    } catch { return 60 }
  })
  const [lastUpdated, setLastUpdated] = useState(null)
  const [selectedAnomaly, setSelectedAnomaly] = useState(null)
  const [alertStatuses, setAlertStatuses] = useState({})
  const [statusFilter, setStatusFilter] = useState(() => {
    try {
      const saved = window.localStorage.getItem('predictive-maintenance.alert-status')
      return ['all', 'new', 'acknowledged', 'resolved'].includes(saved) ? saved : 'all'
    } catch { return 'all' }
  })
  const [severityFilter, setSeverityFilter] = useState(() => {
    try {
      const saved = window.localStorage.getItem('predictive-maintenance.alert-severity')
      return ['all', 'info', 'warning', 'critical'].includes(saved) ? saved : 'all'
    } catch { return 'all' }
  })
  const [alertSortBy, setAlertSortBy] = useState(() => {
    try {
      const saved = window.localStorage.getItem('predictive-maintenance.alert-sort')
      return ['score', 'newest', 'severity'].includes(saved) ? saved : 'score'
    } catch { return 'score' }
  })
  const [serverAlerts, setServerAlerts] = useState([])
  const [serverAlertTotal, setServerAlertTotal] = useState(0)
  const [exportLoading, setExportLoading] = useState(false)
  const [alertsLoading, setAlertsLoading] = useState(false)
  const [alertsRefresh, setAlertsRefresh] = useState(0)
  const [reportSummary, setReportSummary] = useState(null)
  const [reportLoading, setReportLoading] = useState(false)
  const [reportError, setReportError] = useState('')
  const [ingestionStatus, setIngestionStatus] = useState(null)
  const [modelConfig, setModelConfig] = useState(null)
  const [modelConfigError, setModelConfigError] = useState('')
  const [sparkMllibStatus, setSparkMllibStatus] = useState(null)
  const [sparkMllibError, setSparkMllibError] = useState('')
  const [goldData, setGoldData] = useState(null)
  const [qualityData, setQualityData] = useState(null)
  const [mllibPredictions, setMllibPredictions] = useState(null)
  const [mllibOnlyAnomalies, setMllibOnlyAnomalies] = useState(true)
  const [lakehouseLoading, setLakehouseLoading] = useState(false)
  const [lakehouseError, setLakehouseError] = useState('')
  const [lakehouseRefresh, setLakehouseRefresh] = useState(0)
  const [ingestionLoading, setIngestionLoading] = useState(false)
  const [ingestionError, setIngestionError] = useState('')
  const [ingestionRefresh, setIngestionRefresh] = useState(0)
  const [alertHistory, setAlertHistory] = useState([])
  const [historyLoading, setHistoryLoading] = useState(false)
  const [historyRefresh, setHistoryRefresh] = useState(0)

  const loadDashboard = useCallback(async () => {
    setLoading(true)
    setError('')
    try {
      const response = await fetch(`/api/dashboard?limit=${limit}&window_hours=${windowHours}&source=${dashboardSource}`, { cache: 'no-store' })
      const body = await readApiJson(response)
      if (!response.ok) throw new Error(body.detail || 'Le chargement des données a échoué.')
      setData(body)
      setLastUpdated(new Date())
      setAnomalyPage(0)
      setAlertStatuses((current) => ({ ...current, ...Object.fromEntries((body.anomalies || []).map((row) => [alertKey(row), row.status || 'new'])) }))
    } catch (cause) {
      setError(cause.message || 'API indisponible. Vérifiez que le backend est démarré.')
    } finally { setLoading(false) }
  }, [limit, windowHours, dashboardSource])

  useEffect(() => {
    try { window.localStorage.setItem('predictive-maintenance.sensors', JSON.stringify(selectedSensorNames)) } catch {}
  }, [selectedSensorNames])

  useEffect(() => {
    try {
      window.localStorage.setItem('predictive-maintenance.limit', String(limit))
      window.localStorage.setItem('predictive-maintenance.source', dashboardSource)
      window.localStorage.setItem('predictive-maintenance.window-hours', String(windowHours))
      window.localStorage.setItem('predictive-maintenance.auto-refresh', String(autoRefresh))
      window.localStorage.setItem('predictive-maintenance.refresh-seconds', String(refreshSeconds))
      window.localStorage.setItem('predictive-maintenance.alert-page-size', String(alertPageSize))
      window.localStorage.setItem('predictive-maintenance.alert-sort', alertSortBy)
      window.localStorage.setItem('predictive-maintenance.alert-query', anomalyQuery)
      window.localStorage.setItem('predictive-maintenance.alert-min-score', String(minAnomalyScore))
      window.localStorage.setItem('predictive-maintenance.alert-status', statusFilter)
      window.localStorage.setItem('predictive-maintenance.alert-severity', severityFilter)
    } catch {}
  }, [limit, windowHours, autoRefresh, refreshSeconds, alertPageSize, alertSortBy, anomalyQuery, minAnomalyScore, statusFilter, severityFilter, dashboardSource])

  useEffect(() => { loadDashboard() }, [loadDashboard])
  useEffect(() => {
    let active = true
    const checkApi = async () => {
      try {
        const response = await fetch('/api/health', { cache: 'no-store' })
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Health check failed')
        if (active) setApiHealth(body.status === 'ok' ? 'online' : 'degraded')
      } catch {
        if (active) setApiHealth('offline')
      }
    }
    checkApi()
    const timer = window.setInterval(checkApi, 30_000)
    return () => { active = false; window.clearInterval(timer) }
  }, [])
  useEffect(() => {
    if (activeView !== 'alerts') return undefined
    const controller = new AbortController()
    const timer = window.setTimeout(async () => {
      setAlertsLoading(true)
      try {
        const params = new URLSearchParams({
          limit: String(alertPageSize),
          sample_limit: String(limit),
          offset: String(anomalyPage * alertPageSize),
          status: statusFilter,
          severity: severityFilter,
          sort_by: alertSortBy,
          source: dashboardSource,
          q: anomalyQuery.trim(),
          min_score: String(minAnomalyScore),
          window_hours: String(windowHours),
        })
        const response = await fetch(`/api/alerts?${params}`, { cache: 'no-store', signal: controller.signal })
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Le chargement des alertes a echoue.')
        setServerAlerts(body.items || [])
        setServerAlertTotal(body.total || 0)
      } catch (cause) {
        if (cause.name !== 'AbortError') setError(cause.message || 'Impossible de charger les alertes.')
      } finally {
        if (!controller.signal.aborted) setAlertsLoading(false)
      }
    }, 250)
    return () => { window.clearTimeout(timer); controller.abort() }
  }, [activeView, anomalyPage, alertPageSize, anomalyQuery, minAnomalyScore, statusFilter, severityFilter, alertSortBy, alertsRefresh, windowHours, limit, dashboardSource])

  useEffect(() => {
    if (activeView !== 'settings') return undefined
    const controller = new AbortController()
    setIngestionLoading(true)
    setIngestionError('')
    setModelConfigError('')
    setSparkMllibError('')
    fetch('/api/model/config', { cache: 'no-store', signal: controller.signal })
      .then(async (response) => {
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Configuration du modele indisponible.')
        setModelConfig(body)
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setModelConfigError(cause.message) })
    fetch('/api/model/spark-mllib', { cache: 'no-store', signal: controller.signal })
      .then(async (response) => {
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Statut du modèle Spark MLlib indisponible.')
        setSparkMllibStatus(body)
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setSparkMllibError(cause.message) })
    fetch('/api/ingestion/status', { cache: 'no-store', signal: controller.signal })
      .then(async (response) => {
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Ingestion status unavailable.')
        setIngestionStatus(body)
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setIngestionError(cause.message) })
      .finally(() => { if (!controller.signal.aborted) setIngestionLoading(false) })
    return () => controller.abort()
  }, [activeView, ingestionRefresh])

  useEffect(() => {
    if (activeView !== 'lakehouse') return undefined
    const controller = new AbortController()
    setLakehouseLoading(true)
    setLakehouseError('')
    Promise.all([
      fetch('/api/analytics/gold', { cache: 'no-store', signal: controller.signal }).then(readApiJson),
      fetch('/api/analytics/quality', { cache: 'no-store', signal: controller.signal }).then(readApiJson),
      fetch(`/api/model/spark-mllib/predictions?only_anomalies=${mllibOnlyAnomalies}&limit=25`, { cache: 'no-store', signal: controller.signal }).then(readApiJson),
    ])
      .then(([goldBody, qualityBody, predBody]) => {
        setGoldData(goldBody)
        setQualityData(qualityBody)
        setMllibPredictions(predBody)
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setLakehouseError(cause.message) })
      .finally(() => { if (!controller.signal.aborted) setLakehouseLoading(false) })
    return () => controller.abort()
  }, [activeView, mllibOnlyAnomalies, lakehouseRefresh])

  useEffect(() => {
    if (activeView !== 'reports') return undefined
    const controller = new AbortController()
    setReportLoading(true)
    setReportError('')
    fetch(`/api/reports/summary?limit=${limit}&window_hours=${windowHours}&source=${dashboardSource}`, { cache: 'no-store', signal: controller.signal })
      .then(async (response) => {
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Le rapport ne peut pas etre charge.')
        setReportSummary(body)
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setReportError(cause.message) })
      .finally(() => { if (!controller.signal.aborted) setReportLoading(false) })
    return () => controller.abort()
  }, [activeView, limit, windowHours, dashboardSource])

  useEffect(() => {
    const alertId = selectedAnomaly?.alert_id
    if (!alertId) { setAlertHistory([]); return undefined }
    const controller = new AbortController()
    setHistoryLoading(true)
    fetch(`/api/alerts/${alertId}/history`, { cache: 'no-store', signal: controller.signal })
      .then(async (response) => {
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Alert history unavailable.')
        setAlertHistory(body.items || [])
      })
      .catch((cause) => { if (cause.name !== 'AbortError') setAlertHistory([]) })
      .finally(() => { if (!controller.signal.aborted) setHistoryLoading(false) })
    return () => controller.abort()
  }, [selectedAnomaly?.alert_id, historyRefresh])

  useEffect(() => {
    if (!autoRefresh) return undefined
    const interval = window.setInterval(loadDashboard, refreshSeconds * 1000)
    return () => window.clearInterval(interval)
  }, [autoRefresh, refreshSeconds, loadDashboard])
  useEffect(() => {
    if (!selectedAnomaly) return undefined
    const closeOnEscape = (event) => { if (event.key === "Escape") setSelectedAnomaly(null) }
    window.addEventListener("keydown", closeOnEscape)
    return () => window.removeEventListener("keydown", closeOnEscape)
  }, [selectedAnomaly])

  const maxAnomalyScore = useMemo(() => Math.max(...(data?.anomalies || []).map((row) => Number(row.anomaly_score) || 0), 0), [data])
  const filteredAnomalies = useMemo(() => {
    const query = anomalyQuery.trim().toLocaleLowerCase('fr-FR')
    return (data?.anomalies || []).filter((row) => {
      if (Number(row.anomaly_score) < minAnomalyScore) return false
      if (statusFilter !== 'all' && getAlertStatus(row, alertStatuses) !== statusFilter) return false
      if (severityFilter !== 'all' && row.severity !== severityFilter) return false
      if (!query) return true
      return [row.timestamp, row.anomaly_score, row.top_sensor, ...(data?.sensors || []).map((name) => row[name])].join(' ').toLocaleLowerCase('fr-FR').includes(query)
    })
  }, [data, anomalyQuery, minAnomalyScore, statusFilter, severityFilter, alertStatuses])
  const trendSensors = useMemo(() => {
    const sensors = data?.sensors || []
    const selected = selectedSensorNames.filter((name) => sensors.includes(name)).slice(0, 3)
    if (selected.length) return selected
    const preferred = ['Oil_temperature', 'DV_pressure', 'Motor_current']
    const available = preferred.filter((name) => sensors.includes(name))
    return available.length ? available : sensors.slice(0, 3)
  }, [data, selectedSensorNames])
  const qualityScore = useMemo(() => {
    const summaries = Object.values(data?.sensor_summary || {})
    if (!summaries.length) return 0
    return Math.round(100 * summaries.reduce((total, item) => total + (1 - (item.missing_rate || 0)), 0) / summaries.length)
  }, [data])
  const activeSensors = Object.values(data?.sensor_summary || {}).filter((item) => item.valid_rows > 0).length
  const activeAlertCount = (data?.anomalies || []).filter((row) => getAlertStatus(row, alertStatuses) !== 'resolved').length
  const title = navItems.find((item) => item.id === activeView)?.label || 'Vue générale'

  function toggleSensor(name) {
    const current = selectedSensorNames.length ? selectedSensorNames : trendSensors
    if (current.includes(name)) {
      setSelectedSensorNames(current.filter((sensor) => sensor !== name))
    } else if (current.length < 3) {
      setSelectedSensorNames([...current, name])
    }
  }

  async function updateAlertStatus(row, status) {
    const key = alertKey(row)
    setAlertStatuses((current) => ({ ...current, [key]: status }))
    if (!row.alert_id) return
    try {
      const response = await fetch(`/api/alerts/${row.alert_id}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ status }),
      })
      const result = await readApiJson(response)
      if (!response.ok) throw new Error(result.detail || 'Enregistrement impossible.')
      setAlertStatuses((current) => ({ ...current, [key]: result.status }))
      setAlertsRefresh((value) => value + 1)
      setHistoryRefresh((value) => value + 1)
    } catch (cause) {
      setError(`Le statut n’a pas pu être synchronisé avec le serveur : ${cause.message}`)
    }
  }

  async function updateAlertsStatus(rows, status) {
    const alertIds = rows.map((row) => row.alert_id).filter(Boolean)
    if (!alertIds.length) return
    try {
      const response = await fetch('/api/alerts/status', {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ alert_ids: alertIds, status }),
      })
      const result = await readApiJson(response)
      if (!response.ok) throw new Error(result.detail || 'La mise a jour groupee a echoue.')
      setAlertStatuses((current) => ({
        ...current,
        ...Object.fromEntries(rows.map((row) => [alertKey(row), result.status])),
      }))
      setAlertsRefresh((value) => value + 1)
      setHistoryRefresh((value) => value + 1)
    } catch (cause) {
      setError(cause.message || 'Impossible de mettre a jour ces alertes.')
    }
  }

  function exportAnomalies(rows = filteredAnomalies) {
    if (activeView === 'alerts' && rows === serverAlerts) return exportAllFilteredAlerts()
    if (!data || !rows.length) return
    const columns = ['timestamp', 'status', 'severity', 'top_sensor', ...data.sensors, 'anomaly_score']
    const cell = (value) => `"${String(value ?? '').replaceAll('"', '""')}"`
    const csv = '\uFEFF' + [columns, ...rows.map((row) => columns.map((column) => column === 'status' ? ALERT_STATUS_LABELS[getAlertStatus(row, alertStatuses)] : (row[column] ?? '')))].map((row) => row.map(cell).join(';')).join('\r\n')
    const url = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' }))
    const link = document.createElement('a'); link.href = url; link.download = `anomalies-${new Date().toISOString().slice(0, 10)}.csv`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  async function exportAllFilteredAlerts() {
    if (!serverAlertTotal || exportLoading) return
    setExportLoading(true)
    try {
      const allRows = []
      const exportLimit = 500
      for (let offset = 0; offset < serverAlertTotal; offset += exportLimit) {
        const params = new URLSearchParams({
          limit: String(exportLimit),
          sample_limit: String(limit),
          offset: String(offset),
          status: statusFilter,
          severity: severityFilter,
          q: anomalyQuery.trim(),
          min_score: String(minAnomalyScore),
          window_hours: String(windowHours),
          sort_by: alertSortBy,
          source: dashboardSource,
        })
        const response = await fetch(`/api/alerts?${params}`, { cache: 'no-store' })
        const body = await readApiJson(response)
        if (!response.ok) throw new Error(body.detail || 'Impossible de charger toutes les alertes.')
        allRows.push(...(body.items || []))
        if (!body.items?.length) break
      }
      exportAnomalies(allRows)
    } catch (cause) {
      setError(`L’export des alertes a échoué : ${cause.message}`)
    } finally {
      setExportLoading(false)
    }
  }

  function exportSensorQuality() {
    if (!data) return
    const columns = ['sensor', 'valid_rows', 'latest', 'min', 'median', 'max', 'missing_rate', 'anomaly_count']
    const rows = data.sensors.map((sensor) => {
      const item = data.sensor_summary?.[sensor] || {}
      const anomalyCount = (data.anomalies || []).filter((row) => row.top_sensor === sensor).length
      return [sensor, item.valid_rows, item.latest, item.min, item.median, item.max, item.missing_rate, anomalyCount]
    })
    const cell = (value) => `"${String(value ?? '').replaceAll('"', '""')}"`
    const csv = '\uFEFF' + [columns, ...rows].map((row) => row.map(cell).join(';')).join('\r\n')
    const url = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' }))
    const link = document.createElement('a'); link.href = url; link.download = `sensor-quality-${new Date().toISOString().slice(0, 10)}.csv`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  function exportReport() {
    if (!data) return
    const url = URL.createObjectURL(new Blob([JSON.stringify({ generated_at: new Date().toISOString(), filters: { sample_limit: limit, window_hours: windowHours, source: dashboardSource }, report_summary: reportSummary, ...data, anomalies: data.anomalies.map((row) => ({ ...row, status: ALERT_STATUS_LABELS[getAlertStatus(row, alertStatuses)] })) }, null, 2)], { type: 'application/json' }))
    const link = document.createElement('a'); link.href = url; link.download = `maintenance-report-${new Date().toISOString().slice(0, 10)}.json`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }

  return <div className="app-shell">
    <aside className="sidebar">
      <div className="brand-block"><div className="factory-mark"><Icon name="factory" size={26} /></div><div className="brand-copy"><strong>Predictive</strong><span>Maintenance</span></div></div>
      <div className="side-caption">ESPACE DE TRAVAIL</div>
      <nav className="side-nav" aria-label="Navigation principale">{navItems.map((item) => <button key={item.id} className={`nav-item ${activeView === item.id ? 'active' : ''}`} aria-label={item.label} onClick={() => setActiveView(item.id)}><Icon name={item.icon} /><span>{item.label}</span>{item.id === 'alerts' && activeAlertCount > 0 && <b>{number.format(activeAlertCount)}</b>}</button>)}</nav>
      <div className="sidebar-bottom"><div className="system-status"><i className={apiHealth !== 'online' ? 'offline' : ''} /><span>{apiHealth === 'checking' ? 'Vérification API…' : apiHealth === 'online' ? 'API en ligne' : apiHealth === 'degraded' ? 'API dégradée' : 'API indisponible'}</span></div><div className="sidebar-updated">{lastUpdated ? `Mis à jour ${lastUpdated.toLocaleTimeString('fr-FR')}` : 'En attente des données'}</div><div className="sidebar-source">Source<br/><strong>{data?.source || 'dataset_train.csv'}</strong></div></div>
    </aside>
    <main className="main-area">
      <header className="topbar"><div><div className="breadcrumb">SURVEILLANCE INDUSTRIELLE <span>/</span> COMPRESSEUR 01</div><h1>{activeView === 'overview' ? 'Vue générale' : title}</h1></div><div className="topbar-actions">
        <label className="range-control"><select aria-label="Source des données" value={dashboardSource} onChange={(event) => { setDashboardSource(event.target.value); setSelectedAnomaly(null); setAnomalyPage(0) }}><option value="csv">CSV</option><option value="kafka">Kafka</option></select></label><label className="range-control"><Icon name="clock" size={15}/><select aria-label="Periode d analyse" value={windowHours} onChange={(event) => setWindowHours(Number(event.target.value))}><option value={0}>Tout l echantillon</option><option value={1}>Derniere heure</option><option value={6}>6 dernieres heures</option><option value={24}>24 dernieres heures</option><option value={168}>7 derniers jours</option><option value={720}>30 derniers jours</option></select></label><label className="range-control sample-control"><select aria-label="Taille de l echantillon" value={limit} onChange={(event) => setLimit(Number(event.target.value))}><option value={10000}>10 000 lignes</option><option value={30000}>30 000 lignes</option><option value={60000}>60 000 lignes</option><option value={100000}>100 000 lignes</option></select></label>
        <label className="range-control refresh-range"><select aria-label="Fréquence d’actualisation" value={refreshSeconds} onChange={(event) => setRefreshSeconds(Number(event.target.value))}><option value={30}>30 s</option><option value={60}>60 s</option><option value={300}>5 min</option></select></label><button className={`refresh-toggle ${autoRefresh ? 'enabled' : ''}`} onClick={() => setAutoRefresh((value) => !value)} aria-pressed={autoRefresh}><span/>{autoRefresh ? `Auto · ${refreshSeconds} s` : 'Auto en pause'}</button><button className="refresh-button" onClick={loadDashboard} disabled={loading} aria-label="Actualiser maintenant">↻</button><div className="avatar">PM</div>
      </div></header>
      {error && <div className="error-banner"><strong>Connexion indisponible</strong><span>{error}</span><button onClick={loadDashboard}>Réessayer</button></div>}
      {loading && !data && <div className="loading-state"><span className="spinner"/>Chargement des données et analyse des capteurs…</div>}

      {data && <>
        {activeView === 'overview' && <>
          <section className="kpi-grid">
            <article className="kpi-card"><div className="kpi-top"><span>Équipements suivis</span><i className="kpi-icon blue"><Icon name="machine"/></i></div><strong>01</strong><small><i className="trend-up">●</i>Compresseur industriel</small></article>
            <article className="kpi-card"><div className="kpi-top"><span>Capteurs actifs</span><i className="kpi-icon green"><Icon name="sensor"/></i></div><strong>{number.format(activeSensors)}<em> / {number.format(data.sensors.length)}</em></strong><small className="positive">{percent.format(data.sensors.length ? activeSensors / data.sensors.length : 0)} disponibilité</small></article>
            <article className="kpi-card"><div className="kpi-top"><span>Mesures analysées</span><i className="kpi-icon amber"><Icon name="analytics"/></i></div><strong>{number.format(data.rows_analyzed)}</strong><small>Échantillon récent</small></article>
            <article className="kpi-card"><div className="kpi-top"><span>Anomalies détectées</span><i className="kpi-icon red"><Icon name="anomaly"/></i></div><strong>{number.format(data.anomaly_count)}</strong><small className={data.anomaly_count ? 'text-warning' : 'positive'}>{percent.format(data.anomaly_rate)} des mesures</small></article>
          </section>
          <section className="overview-grid overview-top"><SensorTrend rows={data.chart} sensors={trendSensors}/><section className="panel health-panel"><PanelHeading eyebrow="INDICE TECHNIQUE" title="Etat observe"/><div className="health-content"><div className="score-ring" style={{ '--score': `${data.health_score}%` }}><div><strong>{Math.round(data.health_score)}%</strong><span>indice observe</span></div></div><div className="health-details"><div><span>Completude des signaux</span><strong>{qualityScore}%</strong></div><div><span>Taux d'anomalies</span><strong>{percent.format(data.anomaly_rate)}</strong></div><div><span>Capteurs disponibles</span><strong>{activeSensors} / {data.sensors.length}</strong></div><div><span>Periode couverte</span><strong>{data.period?.start ? new Date(data.period.start).toLocaleDateString('fr-FR') : '--'} - {data.period?.end ? new Date(data.period.end).toLocaleDateString('fr-FR') : '--'}</strong></div></div></div><p className="health-index-note">Indice descriptif = completude des signaux x (1 - taux d'anomalies). Il ne predit pas une panne.</p></section></section>
          <section className="overview-grid overview-bottom"><section className="panel anomaly-chart-panel"><PanelHeading eyebrow="ISOLATION FOREST" title="Détection d’anomalies" action={<span className="live-label"><i/>Analyse active</span>}/><div className="anomaly-chart">{data.chart.length ? <ResponsiveContainer width="100%" height="100%"><AreaChart data={data.chart} margin={{ top: 10, right: 8, bottom: 0, left: -18 }}><defs><linearGradient id="anomalyFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#ff5968" stopOpacity={0.32}/><stop offset="100%" stopColor="#ff5968" stopOpacity={0.02}/></linearGradient></defs><CartesianGrid stroke="#202d40" strokeDasharray="3 5" vertical={false}/><XAxis dataKey="timestamp" tickFormatter={(value) => value?.slice(11, 16) || ''} minTickGap={44} tick={{ fill: '#7f91a8', fontSize: 10 }} axisLine={{ stroke: '#344258' }} tickLine={false}/><YAxis tick={{ fill: '#7f91a8', fontSize: 10 }} axisLine={false} tickLine={false}/><Tooltip labelFormatter={(value) => value || 'Horodatage'} contentStyle={{ background: '#111b2a', border: '1px solid #29364a', borderRadius: 8, color: '#e4ebf5' }}/><Area type="monotone" dataKey="anomaly_score" name="Score d’anomalie" stroke="#ff5c68" strokeWidth={1.8} fill="url(#anomalyFill)" dot={(point) => point.payload?.anomaly ? <circle cx={point.cx} cy={point.cy} r={4} fill="#ff5968" stroke="#111b2a" strokeWidth={2}/> : null}/></AreaChart></ResponsiveContainer> : <div className="empty-state">Aucun score disponible.</div>}</div></section><RecentAlerts anomalies={data.anomalies || []} onViewAll={() => setActiveView('alerts')} onSelect={setSelectedAnomaly} statuses={alertStatuses}/></section>
          <div className="footnote">Détection exploratoire non supervisée. Un score élevé signale une mesure inhabituelle, pas une probabilité de panne.</div>
        </>}
        {activeView === 'analytics' && <div className="page-stack"><SensorPicker sensors={data.sensors} selected={trendSensors} onToggle={toggleSensor}/><SensorTrend rows={data.chart} sensors={trendSensors} title="Analyse des tendances"/><QualityTable data={data} onExport={exportSensorQuality}/></div>}
        {activeView === 'alerts' && <div className="page-stack"><AnomalyTable data={data} rows={serverAlerts} total={serverAlertTotal} loading={alertsLoading} query={anomalyQuery} setQuery={setAnomalyQuery} minScore={minAnomalyScore} setMinScore={setMinAnomalyScore} maxScore={maxAnomalyScore} page={anomalyPage} setPage={setAnomalyPage} pageSize={alertPageSize} setPageSize={setAlertPageSize} pageCount={Math.max(1, Math.ceil(serverAlertTotal / alertPageSize))} onExport={() => exportAnomalies(serverAlerts)} onSelect={setSelectedAnomaly} statuses={alertStatuses} onStatusChange={updateAlertStatus} onBulkStatusChange={updateAlertsStatus} statusFilter={statusFilter} setStatusFilter={setStatusFilter} severityFilter={severityFilter} setSeverityFilter={setSeverityFilter} sortBy={alertSortBy} setSortBy={setAlertSortBy} exportLoading={exportLoading}/><RecentAlerts anomalies={data.anomalies || []} onViewAll={() => { setActiveView('alerts'); setStatusFilter('all'); setSeverityFilter('all'); setAnomalyPage(0) }} onSelect={setSelectedAnomaly} statuses={alertStatuses}/></div>}
        {activeView === 'reports' && <section className="report-grid"><article className="panel report-card"><div className="report-icon blue"><Icon name="reports" size={22}/></div><div className="section-kicker">EXPORT DE DONNÉES</div><h2>Rapport complet</h2><p>Résumé JSON avec période, qualité des capteurs, mesures et résultats d’anomalie.</p><div className="report-summary-values">{reportError ? <span className="report-error">{reportError}</span> : reportLoading ? <span>Chargement de la synthèse...</span> : reportSummary ? <><div><small>Indice observe</small><strong>{Math.round(reportSummary.health_score)}%</strong></div><div><small>Mesures analysées</small><strong>{number.format(reportSummary.rows_analyzed)}</strong></div><div><small>Anomalies</small><strong>{number.format(reportSummary.anomaly_count)} · {percent.format(reportSummary.anomaly_rate)}</strong></div><div><small>Priorites critiques / avertissements</small><strong>{number.format(reportSummary.severity_counts?.critical || 0)} / {number.format(reportSummary.severity_counts?.warning || 0)}</strong></div><div><small>À traiter</small><strong>{number.format(reportSummary.status_counts?.new || 0)}</strong></div><div><small>Période</small><strong>{reportSummary.period?.start ? new Date(reportSummary.period.start).toLocaleDateString('fr-FR') : '—'} – {reportSummary.period?.end ? new Date(reportSummary.period.end).toLocaleDateString('fr-FR') : '—'}</strong></div><div className="report-summary-top"><small>Capteurs les plus souvent atypiques</small><span>{reportSummary.top_sensors?.length ? reportSummary.top_sensors.map((item) => `${item.sensor.replaceAll('_', ' ')} (${item.anomaly_count})`).join(' | ') : 'Aucun capteur recurrent'}</span></div></> : <span>Synthèse indisponible.</span>}</div><button className="button-primary" onClick={exportReport}><Icon name="download" size={15}/> Télécharger le rapport JSON</button></article><article className="panel report-card"><div className="report-icon amber"><Icon name="anomaly" size={22}/></div><div className="section-kicker">MESURES ATYPIQUES</div><h2>Export des anomalies</h2><p>Fichier CSV filtré selon la recherche et le score minimum choisis dans la page Alertes.</p><button className="button-primary" onClick={exportAnomalies} disabled={!filteredAnomalies.length}><Icon name="download" size={15}/> Télécharger le CSV ({filteredAnomalies.length})</button></article></section>}
        {activeView === 'settings' && <section className="settings-grid"><article className="panel settings-card"><PanelHeading eyebrow="PRÉFÉRENCES D’AFFICHAGE" title="Configuration du dashboard"/><label className="setting-row"><span><strong>Periode d analyse</strong><small>Filtre les donnees avant le scoring.</small></span><select value={windowHours} onChange={(event) => setWindowHours(Number(event.target.value))}><option value={0}>Tout l echantillon</option><option value={1}>Derniere heure</option><option value={6}>6 dernieres heures</option><option value={24}>24 dernieres heures</option><option value={168}>7 derniers jours</option><option value={720}>30 derniers jours</option></select></label><label className="setting-row"><span><strong>Taille de l’échantillon</strong><small>Nombre de lignes récentes à charger pour l’analyse.</small></span><select value={limit} onChange={(event) => setLimit(Number(event.target.value))}><option value={10000}>10 000 lignes</option><option value={30000}>30 000 lignes</option><option value={60000}>60 000 lignes</option><option value={100000}>100 000 lignes</option></select></label><div className="setting-row"><span><strong>Capteurs du graphique</strong><small>{trendSensors.map((name) => name.replaceAll('_', ' ')).join(', ')}</small></span><button className="button-secondary" onClick={() => setSelectedSensorNames([])}>Reinitialiser</button></div><div className="setting-row"><span><strong>Actualisation automatique</strong><small>Recharge le tableau de bord toutes les {refreshSeconds} secondes.</small></span><button className={`refresh-toggle ${autoRefresh ? 'enabled' : ''}`} onClick={() => setAutoRefresh((value) => !value)}>{autoRefresh ? 'Activée' : 'Désactivée'}</button></div><div className="setting-row"><span><strong>Parametres par defaut</strong><small>Restaure la periode, l echantillon et les capteurs.</small></span><button className="button-secondary" onClick={() => { setLimit(30000); setWindowHours(0); setAutoRefresh(true); setSelectedSensorNames([]) }}>Restaurer</button></div></article><article className="panel settings-card"><PanelHeading eyebrow="MOTEUR D’ANALYSE" title="État du modèle"/><div className="model-info"><span className="model-status-icon"><Icon name="analytics" size={22}/></span><div><strong>Isolation Forest</strong><small>{data.model_info?.trained ? 'Modèle entraîné' : data.model_status}</small></div></div><div className="model-metadata"><div><span>Entraînement</span><strong>{data.model_info?.trained_at ? new Date(data.model_info.trained_at).toLocaleString('fr-FR') : 'Non disponible'}</strong></div><div><span>Lignes utilisées</span><strong>{data.model_info?.training_rows ? number.format(data.model_info.training_rows) : '—'}</strong></div><div><span>Capteurs / variables</span><strong>{data.model_info?.features?.length ? number.format(data.model_info.features.length) : '—'}</strong></div><div><span>Seuil d’anomalies</span><strong>{data.model_info?.contamination != null ? percent.format(data.model_info.contamination) : '—'}</strong></div></div><p className="model-disclaimer">La détection est non supervisée. Les alertes signalent des comportements atypiques et ne prédisent pas une panne future.</p><div className="setting-row"><span><strong>Fichier source</strong><small>{data.source}</small></span><span className="panel-meta">{number.format(data.rows_analyzed)} lignes</span></div></article><article className="panel settings-card"><PanelHeading eyebrow="PIPELINE KAFKA" title="Archives d ingestion" action={<span className={`status-pill ${ingestionStatus?.archive_available ? 'status-acknowledged' : 'status-new'}`}>{ingestionLoading ? 'Chargement...' : ingestionError ? 'Indisponible' : ingestionStatus?.archive_available ? 'Donnees recues' : 'En attente'}</span>}/>{ingestionError ? <p className="model-disclaimer">{ingestionError}</p> : <div className="model-metadata"><div><span>Evenements archives</span><strong>{number.format(ingestionStatus?.archived_events || 0)}</strong></div><div><span>Jours archives</span><strong>{number.format(ingestionStatus?.archive_files || 0)}</strong></div><div><span>Messages invalides</span><strong>{number.format(ingestionStatus?.dead_letter_events || 0)}</strong></div><div><span>Derniere ecriture</span><strong>{ingestionStatus?.latest_modified ? new Date(ingestionStatus.latest_modified).toLocaleString('fr-FR') : 'Aucune'}</strong></div></div>}<button className="button-secondary" onClick={() => setIngestionRefresh((value) => value + 1)}>Actualiser le statut</button></article></section>}
      </>}
      {activeView === 'lakehouse' && <LakehouseView gold={goldData} quality={qualityData} predictions={mllibPredictions} loading={lakehouseLoading} error={lakehouseError} onlyAnomalies={mllibOnlyAnomalies} onToggleAnomalies={() => setMllibOnlyAnomalies((value) => !value)} onRefresh={() => setLakehouseRefresh((value) => value + 1)}/>}
      {activeView === 'settings' && <section className="panel settings-card" aria-live="polite"><PanelHeading eyebrow="CONFIGURATION DU MODELE" title="Parametres actifs" action={<button className="button-secondary" onClick={() => setIngestionRefresh((value) => value + 1)}>Actualiser</button>}/>{modelConfigError ? <p className="model-disclaimer">{modelConfigError}</p> : modelConfig ? <div className="model-metadata"><div><span>Seuil d’anomalies</span><strong>{percent.format(modelConfig.contamination)}</strong></div><div><span>Arbres Isolation Forest</span><strong>{number.format(modelConfig.n_estimators)}</strong></div><div><span>Limite d’entraînement</span><strong>{number.format(modelConfig.max_training_samples)} lignes</strong></div><div><span>Taille des lots d’entraînement</span><strong>{number.format(modelConfig.training_chunk_size)} lignes</strong></div><div><span>Avertissement à</span><strong>{modelConfig.warning_deviation_threshold}×</strong></div><div><span>Critique à</span><strong>{modelConfig.critical_deviation_threshold}×</strong></div><div><span>Modèle</span><strong>{modelConfig.trained ? 'Entraîné' : 'Temporaire'}</strong></div></div> : <p className="model-disclaimer">Chargement de la configuration du modèle…</p>}</section>}
      {['analytics', 'reports'].includes(activeView) && data?.timestamp_quality && <TimestampQualityCard quality={data.timestamp_quality}/>}<footer className="main-footer"><span>Predictive Maintenance <i>·</i> Surveillance des capteurs industriels</span><span>{lastUpdated ? `Dernière mise à jour ${lastUpdated.toLocaleTimeString('fr-FR')}` : 'En attente de données'}</span></footer>
      {selectedAnomaly && <AnomalyDetail row={selectedAnomaly} onClose={() => setSelectedAnomaly(null)} status={getAlertStatus(selectedAnomaly, alertStatuses)} onStatusChange={updateAlertStatus} history={alertHistory} historyLoading={historyLoading}/>}
    </main>
  </div>
}

export default App













