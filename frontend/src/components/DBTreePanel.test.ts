// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createApp, h, nextTick } from 'vue'
import DBTreePanel from './DBTreePanel.vue'

// Multi-database browsing (pg-multi-db-browsing): a database the session
// cannot lazily connect to must surface a node-level error badge with retry —
// never a global toast, never a silently empty tree.

const mocks = vi.hoisted(() => ({
  GetDatabases: vi.fn(),
  GetSchemas: vi.fn(),
  GetTablePage: vi.fn(),
  GetDBCapabilities: vi.fn(),
  msgError: vi.fn(),
  msgSuccess: vi.fn(),
}))

vi.mock('../../bindings/github.com/ys-ll/uniterm/app', () => ({
  GetDatabases: mocks.GetDatabases,
  GetSchemas: mocks.GetSchemas,
  GetTablePage: mocks.GetTablePage,
  GetDBCapabilities: mocks.GetDBCapabilities,
  CreateDatabase: vi.fn(),
  DropDatabase: vi.fn(),
  DropSchema: vi.fn(),
  CreateTable: vi.fn(),
  DropTable: vi.fn(),
  DropView: vi.fn(),
  TruncateTable: vi.fn(),
  CopyTable: vi.fn(),
  DumpTable: vi.fn(),
  SaveFileDialogFiltered: vi.fn(),
  WriteFileBase64: vi.fn(),
  OpenFileDialogFiltered: vi.fn(),
  ReadFileBase64: vi.fn(),
  ExecuteSQLScript: vi.fn(),
}))

vi.mock('../i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))

vi.mock('../services/message', () => ({
  msg: { error: mocks.msgError, success: mocks.msgSuccess, warning: vi.fn(), info: vi.fn() },
}))

vi.mock('../services/webSftpBridge', () => ({
  isWebServerMode: () => false,
  pickBrowserFiles: vi.fn(),
  readBrowserFileAsText: vi.fn(),
  saveBase64InWebServerMode: vi.fn(),
}))

vi.mock('../utils/androidSave', () => ({ tryAndroidSave: vi.fn(async () => 'fallback') }))

class ResizeObserverStub {
  observe() {}
  unobserve() {}
  disconnect() {}
}

let unmount: (() => void) | undefined

beforeEach(() => {
  ;(globalThis as any).ResizeObserver = ResizeObserverStub
  mocks.GetDatabases.mockResolvedValue(['postgres', 'appdb'])
  mocks.GetDBCapabilities.mockResolvedValue({})
  mocks.GetTablePage.mockResolvedValue([[], 0])
})

afterEach(() => {
  unmount?.()
  unmount = undefined
  document.body.innerHTML = ''
  vi.clearAllMocks()
})

async function flush(times = 10) {
  for (let i = 0; i < times; i++) {
    await Promise.resolve()
    await nextTick()
  }
}

async function mount() {
  const root = document.createElement('div')
  document.body.append(root)
  const app = createApp({
    render: () =>
      h(DBTreePanel, { sessionId: 's1', defaultDbName: 'postgres', dbType: 'postgres' }),
  })
  app.mount(root)
  unmount = () => {
    app.unmount()
    root.remove()
  }
  await flush()
  return root
}

function click(el: Element | null) {
  expect(el, 'expected element to exist').toBeTruthy()
  el!.dispatchEvent(new MouseEvent('click', { bubbles: true }))
}

describe('DBTreePanel fan-out node errors', () => {
  it('shows a node-level badge (no global toast, no table fetch) when lazy connect fails', async () => {
    mocks.GetSchemas.mockImplementation((_sid: string, db: string) =>
      db === 'appdb'
        ? Promise.reject(new Error('permission denied for database appdb'))
        : Promise.resolve(['public']),
    )
    const root = await mount()

    expect(root.querySelector('[data-db-row="postgres"]')).toBeTruthy()
    expect(root.querySelector('[data-db-row="appdb"]')).toBeTruthy()
    expect(root.querySelector('.db-error')).toBeNull()

    click(root.querySelector('[data-db-row="appdb"] .db-arrow'))
    await flush()

    // The failed database reports on its own node only.
    const badge = root.querySelector('[data-db-row="appdb"] .db-error')
    expect(badge).toBeTruthy()
    expect(badge!.getAttribute('title')).toContain('permission denied for database appdb')
    expect(root.querySelector('[data-db-row="appdb"] .db-retry')).toBeTruthy()
    expect(mocks.msgError).not.toHaveBeenCalled()
    // No table fetch attempted on the dead handle.
    expect(mocks.GetTablePage).not.toHaveBeenCalled()
    // The healthy sibling node is unaffected.
    expect(root.querySelector('[data-db-row="postgres"] .db-error')).toBeNull()
  })

  it('retry clears the badge and loads the schema level once the connect succeeds', async () => {
    let denyAppdb = true
    mocks.GetSchemas.mockImplementation((_sid: string, db: string) =>
      db === 'appdb' && denyAppdb
        ? Promise.reject(new Error('permission denied for database appdb'))
        : Promise.resolve(['public']),
    )
    const root = await mount()

    click(root.querySelector('[data-db-row="appdb"] .db-arrow'))
    await flush()
    expect(root.querySelector('[data-db-row="appdb"] .db-error')).toBeTruthy()

    denyAppdb = false
    click(root.querySelector('[data-db-row="appdb"] .db-retry'))
    await flush()

    expect(root.querySelector('[data-db-row="appdb"] .db-error')).toBeNull()
    // Schema level now renders; tables stay with the (collapsed) schema node.
    expect(root.querySelector('[data-schema-row="appdb.public"]')).toBeTruthy()
    expect(mocks.msgError).not.toHaveBeenCalled()
  })
})
