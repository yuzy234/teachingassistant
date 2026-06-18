import React, { useEffect, useState } from 'react'
import { BrowserRouter, Routes, Route, useNavigate, useParams, useSearchParams } from 'react-router-dom'

const STATUS_ICON = {
  pending:  '⏳',
  running:  '🔄',
  done:     '✅',
  failed:   '❌',
}

const STATUS_LABEL = {
  pending:  '等待中',
  running:  '进行中',
  done:     '已完成',
  failed:   '已失败',
}

// Read token from URL or localStorage
function getToken() {
  const params = new URLSearchParams(window.location.search)
  const t = params.get('token')
  if (t) {
    localStorage.setItem('cw_token', t)
    return t
  }
  return localStorage.getItem('cw_token') || ''
}

function apiFetch(path, token) {
  return fetch(`/api${path}`, {
    headers: { Authorization: `Bearer ${token}` },
  }).then(r => {
    if (!r.ok) throw new Error(`HTTP ${r.status}`)
    return r.json()
  })
}

// ─── Task List Page ───────────────────────────────────────────────

function TaskList() {
  const [tasks, setTasks] = useState([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [filter, setFilter] = useState('all')
  const navigate = useNavigate()
  const token = getToken()

  useEffect(() => {
    if (!token) { setError('未登录，请通过 IM 卡片链接进入。'); setLoading(false); return }
    apiFetch('/tasks', token)
      .then(data => { setTasks(data); setLoading(false) })
      .catch(e => { setError(e.message); setLoading(false) })
  }, [token])

  // Poll for status updates every 5s
  useEffect(() => {
    if (!token) return
    const id = setInterval(() => {
      apiFetch('/tasks', token).then(setTasks).catch(() => {})
    }, 5000)
    return () => clearInterval(id)
  }, [token])

  const filtered = filter === 'all' ? tasks : tasks.filter(t => t.status === filter)

  if (loading) return <div style={s.center}>加载中...</div>
  if (error) return <div style={s.center}>{error}</div>

  return (
    <div style={s.page}>
      <div style={s.header}>
        <h2 style={s.title}>我的任务</h2>
        <div style={s.filters}>
          {['all','pending','running','done','failed'].map(f => (
            <button key={f} onClick={() => setFilter(f)}
              style={{ ...s.filterBtn, ...(filter === f ? s.filterActive : {}) }}>
              {f === 'all' ? '全部' : STATUS_LABEL[f]}
            </button>
          ))}
        </div>
      </div>

      {filtered.length === 0
        ? <div style={s.empty}>暂无任务</div>
        : (
          <table style={s.table}>
            <thead>
              <tr>
                <th style={s.th}>状态</th>
                <th style={s.th}>任务</th>
                <th style={s.th}>渠道</th>
                <th style={s.th}>时间</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map(t => (
                <tr key={t.id} style={s.tr} onClick={() => navigate(`/task/${t.id}`)}>
                  <td style={s.td}>{STATUS_ICON[t.status] || t.status}</td>
                  <td style={{ ...s.td, ...s.taskTitle }}>{t.title || t.input?.slice(0, 50)}</td>
                  <td style={s.td}>{t.channel || '-'}</td>
                  <td style={s.td}>{formatTime(t.created_at)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )
      }
    </div>
  )
}

// ─── Task Detail Page ─────────────────────────────────────────────

function TaskDetail() {
  const { id } = useParams()
  const [task, setTask] = useState(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const navigate = useNavigate()
  const token = getToken()

  useEffect(() => {
    if (!token) { setError('未登录'); setLoading(false); return }
    apiFetch(`/tasks/${id}`, token)
      .then(data => { setTask(data); setLoading(false) })
      .catch(e => { setError(e.message); setLoading(false) })
  }, [id, token])

  // Poll if still running
  useEffect(() => {
    if (!task || task.status === 'done' || task.status === 'failed') return
    const timer = setInterval(() => {
      apiFetch(`/tasks/${id}`, token).then(setTask).catch(() => {})
    }, 3000)
    return () => clearInterval(timer)
  }, [task, id, token])

  if (loading) return <div style={s.center}>加载中...</div>
  if (error) return <div style={s.center}>{error}</div>

  return (
    <div style={s.page}>
      <button onClick={() => navigate(-1)} style={s.back}>← 返回</button>
      <div style={s.detailCard}>
        <div style={s.detailHeader}>
          <span>{STATUS_ICON[task.status]}</span>
          <span style={s.detailStatus}>{STATUS_LABEL[task.status] || task.status}</span>
          <span style={s.detailChannel}>{task.channel}</span>
        </div>
        <h3 style={s.detailTitle}>{task.title}</h3>
        <div style={s.detailTime}>{formatTime(task.created_at)}</div>

        <div style={s.section}>
          <div style={s.sectionLabel}>原始消息</div>
          <div style={s.sectionContent}>{task.input || '—'}</div>
        </div>

        <div style={s.section}>
          <div style={s.sectionLabel}>AI 回复</div>
          <div style={s.sectionContent}>
            {task.result
              ? <pre style={s.result}>{task.result}</pre>
              : (task.status === 'pending' || task.status === 'running')
                ? <span style={{ color: '#888' }}>处理中...</span>
                : '—'
            }
          </div>
        </div>

        <div style={s.idRow}>任务 ID: {task.id}</div>
      </div>
    </div>
  )
}

function formatTime(iso) {
  if (!iso) return '—'
  const d = new Date(iso)
  const now = new Date()
  const diff = now - d
  if (diff < 60000) return '刚刚'
  if (diff < 3600000) return `${Math.floor(diff / 60000)}分钟前`
  if (d.toDateString() === now.toDateString()) {
    return d.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })
  }
  return d.toLocaleDateString('zh-CN', { month: 'numeric', day: 'numeric' })
}

// ─── Styles ────────────────────────────────────────────────────────

const s = {
  page: { maxWidth: 760, margin: '0 auto', padding: '16px' },
  center: { textAlign: 'center', marginTop: 80, color: '#888' },
  header: { display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 16 },
  title: { fontSize: 20, fontWeight: 600, color: '#1a1a1a' },
  filters: { display: 'flex', gap: 6 },
  filterBtn: { padding: '4px 10px', border: '1px solid #ddd', borderRadius: 6, cursor: 'pointer', background: '#fff', fontSize: 13 },
  filterActive: { background: '#1a73e8', color: '#fff', borderColor: '#1a73e8' },
  empty: { textAlign: 'center', padding: 40, color: '#aaa' },
  table: { width: '100%', borderCollapse: 'collapse', background: '#fff', borderRadius: 8, overflow: 'hidden', boxShadow: '0 1px 4px rgba(0,0,0,.08)' },
  th: { padding: '10px 12px', background: '#f8f8f8', textAlign: 'left', fontSize: 12, color: '#666', fontWeight: 600, borderBottom: '1px solid #eee' },
  tr: { cursor: 'pointer', transition: 'background .15s' },
  td: { padding: '12px 12px', borderBottom: '1px solid #f0f0f0', fontSize: 14, color: '#333' },
  taskTitle: { fontWeight: 500, color: '#111' },
  back: { background: 'none', border: 'none', cursor: 'pointer', color: '#1a73e8', fontSize: 14, marginBottom: 12 },
  detailCard: { background: '#fff', borderRadius: 10, padding: 20, boxShadow: '0 1px 6px rgba(0,0,0,.1)' },
  detailHeader: { display: 'flex', alignItems: 'center', gap: 8, marginBottom: 10 },
  detailStatus: { fontWeight: 600, fontSize: 15 },
  detailChannel: { marginLeft: 'auto', fontSize: 12, color: '#888', background: '#f0f0f0', padding: '2px 8px', borderRadius: 10 },
  detailTitle: { fontSize: 17, fontWeight: 600, marginBottom: 4, color: '#1a1a1a' },
  detailTime: { fontSize: 12, color: '#aaa', marginBottom: 16 },
  section: { marginBottom: 16 },
  sectionLabel: { fontSize: 12, color: '#888', fontWeight: 600, marginBottom: 4, textTransform: 'uppercase', letterSpacing: 0.5 },
  sectionContent: { fontSize: 14, color: '#333', lineHeight: 1.6 },
  result: { whiteSpace: 'pre-wrap', fontSize: 14, color: '#1a1a1a', lineHeight: 1.7, fontFamily: 'inherit' },
  idRow: { fontSize: 11, color: '#ccc', marginTop: 16, textAlign: 'right' },
}

export default function App() {
  return (
    <BrowserRouter basename="/taskboard">
      <Routes>
        <Route path="/" element={<TaskList />} />
        <Route path="/task/:id" element={<TaskDetail />} />
      </Routes>
    </BrowserRouter>
  )
}
