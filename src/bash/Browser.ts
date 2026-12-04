import type * as FileSystem from './FileSystem.ts'
import * as Js from './Js.ts'
import type * as Python from './Python.ts'
import { decode, fromBase64, parentOf } from './internal/Fs.ts'
import * as PlaywrightPython from './internal/PlaywrightPython.ts'

export type BrowserOptions = {
  fetch?: typeof fetch | undefined
  fs?: FileSystem.FileSystem | undefined
}

export type LayoutBox = {
  height: number
  width: number
  x: number
  y: number
}

export type VirtualNode = {
  attributes: Map<string, string>
  checked: boolean
  children: VirtualNode[]
  kind: 'document' | 'element' | 'text'
  listeners: Map<string, ((event: Record<string, unknown>) => unknown)[]>
  parent: VirtualNode | null
  tag: string
  text: string
  value: string
}

type StyleRule = {
  decls: Record<string, string>
  order: number
  selector: string
  specificity: number
}

const autoEvents = ['onload', 'onerror', 'onpageshow', 'onanimationstart', 'onbegin']

const interactEvents = [
  'onclick',
  'onmouseover',
  'onmousedown',
  'onmouseup',
  'onpointerdown',
  'onpointerup',
  'onfocus',
  'oninput',
  'onchange',
  'onsubmit',
  'onblur',
  'onkeydown',
  'onkeyup',
]

const inheritedProps = new Set([
  'color',
  'font-family',
  'font-size',
  'font-style',
  'font-weight',
  'letter-spacing',
  'line-height',
  'text-align',
  'visibility',
  'white-space',
])

const namedColors: Record<string, readonly [number, number, number] | null> = {
  black: [0, 0, 0],
  blue: [0, 0, 255],
  cyan: [0, 255, 255],
  gray: [128, 128, 128],
  green: [0, 128, 0],
  grey: [128, 128, 128],
  magenta: [255, 0, 255],
  navy: [0, 0, 128],
  orange: [255, 165, 0],
  purple: [128, 0, 128],
  red: [255, 0, 0],
  silver: [192, 192, 192],
  teal: [0, 128, 128],
  transparent: null,
  white: [255, 255, 255],
  yellow: [255, 255, 0],
}

const rawTextTags = new Set(['noscript', 'script', 'style', 'textarea', 'title'])

const voidTags = new Set([
  'area',
  'base',
  'br',
  'col',
  'embed',
  'hr',
  'img',
  'input',
  'link',
  'meta',
  'param',
  'source',
  'track',
  'wbr',
])

function decodeEntities(text: string): string {
  return text
    .replace(/&#x([0-9a-f]+);/gi, (_, hex: string) => {
      const code = parseInt(hex, 16)
      return Number.isFinite(code) && code <= 0x10ffff ? String.fromCodePoint(code) : _
    })
    .replace(/&#([0-9]+);/g, (_, dec: string) => {
      const code = parseInt(dec, 10)
      return Number.isFinite(code) && code <= 0x10ffff ? String.fromCodePoint(code) : _
    })
    .replaceAll('&lt;', '<')
    .replaceAll('&gt;', '>')
    .replaceAll('&quot;', '"')
    .replaceAll('&#39;', "'")
    .replaceAll('&apos;', "'")
    .replaceAll('&nbsp;', ' ')
    .replaceAll('&amp;', '&')
}

function escapeHtml(text: string): string {
  return text
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
}

function createNode(kind: VirtualNode['kind'], tag = '', text = ''): VirtualNode {
  return {
    attributes: new Map(),
    checked: false,
    children: [],
    kind,
    listeners: new Map(),
    parent: null,
    tag: tag.toLowerCase(),
    text,
    value: '',
  }
}

function appendChild(parent: VirtualNode, child: VirtualNode): VirtualNode {
  if (child.parent) {
    const idx = child.parent.children.indexOf(child)
    if (idx >= 0) child.parent.children.splice(idx, 1)
  }
  child.parent = parent
  parent.children.push(child)
  return child
}

export function parseHtml(html: string): VirtualNode {
  const root = createNode('document', '#document')
  const stack: VirtualNode[] = [root]
  let i = 0
  const n = html.length
  while (i < n) {
    const lt = html.indexOf('<', i)
    if (lt < 0) {
      const rest = html.slice(i)
      if (rest) appendChild(stack.at(-1)!, createNode('text', '#text', decodeEntities(rest)))
      break
    }
    if (lt > i)
      appendChild(stack.at(-1)!, createNode('text', '#text', decodeEntities(html.slice(i, lt))))
    if (html.startsWith('<!--', lt)) {
      const end = html.indexOf('-->', lt + 4)
      i = end < 0 ? n : end + 3
      continue
    }
    if (html.startsWith('<!', lt) || html.startsWith('<?', lt)) {
      const end = html.indexOf('>', lt + 2)
      i = end < 0 ? n : end + 1
      continue
    }
    if (html[lt + 1] === '/') {
      const end = html.indexOf('>', lt + 2)
      const closeTag = (end < 0 ? html.slice(lt + 2) : html.slice(lt + 2, end)).trim().toLowerCase()
      for (let k = stack.length - 1; k >= 1; k--) {
        if (stack[k]!.tag === closeTag) {
          stack.length = k
          break
        }
      }
      i = end < 0 ? n : end + 1
      continue
    }
    let j = lt + 1
    while (j < n && /[A-Za-z0-9:-]/.test(html[j]!)) j++
    const tag = html.slice(lt + 1, j).toLowerCase()
    if (!tag) {
      appendChild(stack.at(-1)!, createNode('text', '#text', '<'))
      i = lt + 1
      continue
    }
    const el = createNode('element', tag)
    let selfClosing = false
    while (j < n) {
      while (j < n && /\s/.test(html[j]!)) j++
      if (html[j] === '>') {
        j++
        break
      }
      if (html[j] === '/' && html[j + 1] === '>') {
        selfClosing = true
        j += 2
        break
      }
      const attrStart = j
      while (j < n && !/[\s=/>]/.test(html[j]!)) j++
      const name = html.slice(attrStart, j).toLowerCase()
      if (!name) {
        j++
        continue
      }
      while (j < n && /\s/.test(html[j]!)) j++
      let val = ''
      if (html[j] === '=') {
        j++
        while (j < n && /\s/.test(html[j]!)) j++
        if (html[j] === '"' || html[j] === "'") {
          const q = html[j++]!
          const vStart = j
          while (j < n && html[j] !== q) j++
          val = decodeEntities(html.slice(vStart, j))
          if (html[j] === q) j++
        } else {
          const vStart = j
          while (j < n && !/[\s>]/.test(html[j]!)) j++
          val = decodeEntities(html.slice(vStart, j))
        }
      }
      el.attributes.set(name, val)
      if (name === 'value') el.value = val
      if (name === 'checked') el.checked = true
    }
    const top = stack.at(-1)!
    if (
      (tag === 'p' && top.tag === 'p') ||
      (tag === 'li' && top.tag === 'li') ||
      (tag === 'option' && top.tag === 'option') ||
      ((tag === 'td' || tag === 'th') && (top.tag === 'td' || top.tag === 'th')) ||
      (tag === 'tr' && top.tag === 'tr')
    )
      stack.pop()
    appendChild(stack.at(-1)!, el)
    if (rawTextTags.has(tag)) {
      const closeRe = new RegExp('</' + tag + '\\s*>', 'i')
      const match = closeRe.exec(html.slice(j))
      const content = match ? html.slice(j, j + match.index) : html.slice(j)
      if (content) {
        const text = tag === 'script' || tag === 'style' ? content : decodeEntities(content)
        appendChild(el, createNode('text', '#text', text))
        if (tag === 'textarea') el.value = text
      }
      i = match ? j + match.index + match[0].length : n
      continue
    }
    if (!selfClosing && !voidTags.has(tag)) stack.push(el)
    i = j
  }
  return root
}

export function serializeHtml(target: VirtualNode): string {
  if (target.kind === 'text') return target.text
  if (target.kind === 'document') return target.children.map(serializeHtml).join('')
  const attrs = [...target.attributes.entries()]
    .map((entry) =>
      entry[1] === '' ? ' ' + entry[0] : ' ' + entry[0] + '="' + escapeHtml(entry[1]) + '"',
    )
    .join('')
  if (voidTags.has(target.tag)) return '<' + target.tag + attrs + '>'
  return (
    '<' +
    target.tag +
    attrs +
    '>' +
    target.children.map(serializeHtml).join('') +
    '</' +
    target.tag +
    '>'
  )
}

function textOf(target: VirtualNode): string {
  if (target.kind === 'text') return target.text
  if (target.tag === 'script' || target.tag === 'style') return ''
  return target.children.map(textOf).join('')
}

function walk(root: VirtualNode, out: VirtualNode[] = []): VirtualNode[] {
  for (const child of root.children) {
    if (child.kind === 'element') out.push(child)
    walk(child, out)
  }
  return out
}

function matchesNth(index: number, expr: string): boolean {
  const s = expr.trim().toLowerCase()
  if (s === 'odd') return index % 2 === 1
  if (s === 'even') return index % 2 === 0
  if (/^\d+$/.test(s)) return index === Number(s)
  const m = /^([+-]?\d*)n(?:\s*([+-])\s*(\d+))?$/.exec(s)
  if (!m) return false
  const aStr = m[1] ?? ''
  const a = aStr === '' || aStr === '+' ? 1 : aStr === '-' ? -1 : Number(aStr)
  const b = m[3] ? (m[2] === '-' ? -Number(m[3]) : Number(m[3])) : 0
  if (a === 0) return index === b
  const diff = index - b
  return diff % a === 0 && diff / a >= 0
}

function matchesSimple(el: VirtualNode, selector: string): boolean {
  let rest = selector.trim()
  if (!rest || rest === '*') return true
  const hasText = /:has-text\((?:"([^"]*)"|'([^']*)'|([^)]*))\)/i.exec(rest)
  if (hasText) {
    const wanted = hasText[1] ?? hasText[2] ?? hasText[3] ?? ''
    if (!textOf(el).includes(wanted)) return false
    rest = rest.replace(hasText[0], '')
  }
  const notMatch = /:not\(([^)]+)\)/i.exec(rest)
  if (notMatch) {
    if (matchesSimple(el, notMatch[1]!)) return false
    rest = rest.replace(notMatch[0], '')
  }
  const isMatch = /:(?:is|where)\(([^)]+)\)/i.exec(rest)
  if (isMatch) {
    const alts = isMatch[1]!.split(',').map((s) => s.trim())
    if (!alts.some((alt) => matchesSimple(el, alt))) return false
    rest = rest.replace(isMatch[0], '')
  }
  const hasMatch = /:has\(([^)]+)\)/i.exec(rest)
  if (hasMatch) {
    if (!queryAll(el, hasMatch[1]!).length) return false
    rest = rest.replace(hasMatch[0], '')
  }
  for (const pseudo of rest.match(/:[a-z-]+(?:\([^)]*\))?/gi) ?? []) {
    rest = rest.replace(pseudo, '')
    const low = pseudo.toLowerCase()
    if (low === ':checked' && !el.checked) return false
    if (low === ':disabled' && !el.attributes.has('disabled')) return false
    if (low === ':enabled' && el.attributes.has('disabled')) return false
    if (low === ':empty' && el.children.length > 0) return false
    if (low === ':visible' && !isElementVisible(el)) return false
    if (low === ':hidden' && isElementVisible(el)) return false
    if (low === ':first-child') {
      const sibs = (el.parent?.children ?? []).filter((c) => c.kind === 'element')
      if (sibs[0] !== el) return false
    }
    if (low === ':last-child') {
      const sibs = (el.parent?.children ?? []).filter((c) => c.kind === 'element')
      if (sibs.at(-1) !== el) return false
    }
    const nth = /^:nth-child\(([^)]+)\)$/i.exec(low)
    if (nth) {
      const sibs = (el.parent?.children ?? []).filter((c) => c.kind === 'element')
      const pos = sibs.indexOf(el) + 1
      if (pos <= 0 || !matchesNth(pos, nth[1]!)) return false
    }
  }
  for (const attr of rest.match(/\[[^\]]+\]/g) ?? []) {
    rest = rest.replace(attr, '')
    const parsed =
      /^\[([a-z0-9_:-]+)(?:(\^=|\$=|\*=|~=|\\|=|=)(?:"([^"]*)"|'([^']*)'|([^\]]*)))?\]$/i.exec(attr)
    if (!parsed) return false
    const attrName = parsed[1]!.toLowerCase()
    if (!el.attributes.has(attrName)) return false
    if (parsed[2]) {
      const actual = el.attributes.get(attrName) ?? ''
      const expected = parsed[3] ?? parsed[4] ?? parsed[5] ?? ''
      if (parsed[2] === '=' && actual !== expected) return false
      if (parsed[2] === '^=' && !actual.startsWith(expected)) return false
      if (parsed[2] === '$=' && !actual.endsWith(expected)) return false
      if (parsed[2] === '*=' && !actual.includes(expected)) return false
      if (parsed[2] === '~=' && !actual.split(/\s+/).includes(expected)) return false
      if (parsed[2] === '|=' && actual !== expected && !actual.startsWith(expected + '-'))
        return false
    }
  }
  for (const id of rest.match(/#[A-Za-z0-9_-]+/g) ?? []) {
    rest = rest.replace(id, '')
    if (el.attributes.get('id') !== id.slice(1)) return false
  }
  for (const cls of rest.match(/\.[A-Za-z0-9_-]+/g) ?? []) {
    rest = rest.replace(cls, '')
    const classes = (el.attributes.get('class') ?? '').split(/\s+/).filter(Boolean)
    if (!classes.includes(cls.slice(1))) return false
  }
  if (rest && rest !== '*' && el.tag !== rest.toLowerCase()) return false
  return true
}

function matchesChain(el: VirtualNode, selector: string): boolean {
  const tokens = selector
    .trim()
    .replace(/\s*([>+~])\s*/g, ' $1 ')
    .split(/\s+/)
    .filter(Boolean)
  if (!tokens.length) return false
  if (!matchesSimple(el, tokens.at(-1)!)) return false
  let cur: VirtualNode | null = el
  let idx = tokens.length - 2
  while (idx >= 0) {
    const tok = tokens[idx]!
    if (tok === '>') {
      cur = cur?.parent ?? null
      if (!cur || cur.kind !== 'element' || idx < 1 || !matchesSimple(cur, tokens[idx - 1]!))
        return false
      idx -= 2
      continue
    }
    if (tok === '+') {
      const prevEl: VirtualNode | null = cur
      const sibs: VirtualNode[] = (prevEl?.parent?.children ?? []).filter(
        (c) => c.kind === 'element',
      )
      const at: number = prevEl ? sibs.indexOf(prevEl) : -1
      cur = at > 0 ? sibs[at - 1]! : null
      if (!cur || idx < 1 || !matchesSimple(cur, tokens[idx - 1]!)) return false
      idx -= 2
      continue
    }
    if (tok === '~') {
      const prevEl: VirtualNode | null = cur
      const sibs: VirtualNode[] = (prevEl?.parent?.children ?? []).filter(
        (c) => c.kind === 'element',
      )
      const at: number = prevEl ? sibs.indexOf(prevEl) : -1
      const found: VirtualNode | undefined = sibs
        .slice(0, Math.max(0, at))
        .reverse()
        .find((s: VirtualNode) => idx >= 1 && matchesSimple(s, tokens[idx - 1]!))
      if (!found) return false
      cur = found
      idx -= 2
      continue
    }
    let ancestor: VirtualNode | null = cur?.parent ?? null
    let found: VirtualNode | null = null
    while (ancestor && ancestor.kind === 'element') {
      if (matchesSimple(ancestor, tok)) {
        found = ancestor
        break
      }
      ancestor = ancestor.parent
    }
    if (!found) return false
    cur = found
    idx--
  }
  return true
}

export function queryAll(root: VirtualNode, selector: string): VirtualNode[] {
  const trimmed = selector.trim()
  if (trimmed.includes('>>')) {
    const parts = trimmed
      .split('>>')
      .map((s) => s.trim())
      .filter(Boolean)
    let nodes: VirtualNode[] = [root]
    for (const part of parts) nodes = nodes.flatMap((n) => queryAll(n, part))
    return nodes
  }
  if (trimmed.startsWith('text=')) {
    const wanted = trimmed.slice(5).replace(/^["']|["']$/g, '')
    return walk(root).filter((el) => textOf(el).includes(wanted))
  }
  if (trimmed.startsWith('role=')) {
    const role = trimmed.slice(5).trim()
    return walk(root).filter((el) => implicitRole(el) === role)
  }
  const branches = trimmed
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean)
  const elements = walk(root)
  return elements.filter((el) => branches.some((b) => matchesChain(el, b)))
}

function implicitRole(el: VirtualNode): string {
  const explicit = el.attributes.get('role')
  if (explicit) return explicit
  if (el.tag === 'button') return 'button'
  if (el.tag === 'a' && el.attributes.has('href')) return 'link'
  if (el.tag === 'input') {
    const t = (el.attributes.get('type') ?? 'text').toLowerCase()
    if (t === 'checkbox') return 'checkbox'
    if (t === 'radio') return 'radio'
    if (t === 'submit' || t === 'button') return 'button'
    return 'textbox'
  }
  if (el.tag === 'textarea') return 'textbox'
  if (el.tag === 'select') return 'combobox'
  if (/^h[1-6]$/.test(el.tag)) return 'heading'
  if (el.tag === 'img') return 'img'
  if (el.tag === 'nav') return 'navigation'
  if (el.tag === 'main') return 'main'
  return ''
}

function parseDecls(raw: string): Record<string, string> {
  const out: Record<string, string> = {}
  for (const part of raw.split(';')) {
    const at = part.indexOf(':')
    if (at > 0) out[part.slice(0, at).trim().toLowerCase()] = part.slice(at + 1).trim()
  }
  return out
}

function specificityOf(selector: string): number {
  const ids = (selector.match(/#[A-Za-z0-9_-]+/g) ?? []).length
  const classes =
    (selector.match(/\.[A-Za-z0-9_-]+/g) ?? []).length +
    (selector.match(/\[[^\]]+\]/g) ?? []).length +
    (selector.match(/:[a-z-]+/gi) ?? []).length
  const tags = (
    selector
      .replace(/#[A-Za-z0-9_-]+/g, '')
      .replace(/\.[A-Za-z0-9_-]+/g, '')
      .replace(/\[[^\]]+\]/g, '')
      .replace(/:[a-z-]+(?:\([^)]*\))?/gi, '')
      .match(/\b[a-z][a-z0-9-]*\b/gi) ?? []
  ).length
  return ids * 10000 + classes * 100 + tags
}

function parseStylesheets(doc: VirtualNode): StyleRule[] {
  const rules: StyleRule[] = []
  let order = 0
  for (const el of walk(doc)) {
    if (el.tag !== 'style') continue
    const css = el.children
      .filter((c) => c.kind === 'text')
      .map((c) => c.text)
      .join('')
      .replace(/\/\*[\s\S]*?\*\//g, '')
    for (const match of css.matchAll(/([^{}@]+)\{([^{}]*)\}/g)) {
      const sels = match[1]!
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
      const decls = parseDecls(match[2]!)
      for (const selector of sels)
        rules.push({ decls, order: order++, selector, specificity: specificityOf(selector) })
    }
  }
  return rules
}

function resolveVars(value: string, vars: Record<string, string>): string {
  return value.replace(
    /var\(\s*(--[A-Za-z0-9_-]+)\s*(?:,\s*([^)]+))?\)/g,
    (_, name: string, fallback: string | undefined) => vars[name] ?? fallback?.trim() ?? '',
  )
}

export function computeStyles(doc: VirtualNode): Map<VirtualNode, Record<string, string>> {
  const rules = parseStylesheets(doc)
  const styles = new Map<VirtualNode, Record<string, string>>()
  const varsByNode = new Map<VirtualNode, Record<string, string>>()

  const visit = (
    node: VirtualNode,
    parentStyle: Record<string, string>,
    parentVars: Record<string, string>,
  ) => {
    if (node.kind === 'element') {
      const matched = rules
        .filter((r) => matchesChain(node, r.selector))
        .sort((a, b) => a.specificity - b.specificity || a.order - b.order)
      const merged: Record<string, string> = {}
      for (const prop of inheritedProps)
        if (parentStyle[prop] !== undefined) merged[prop] = parentStyle[prop]!
      const vars: Record<string, string> = { ...parentVars }
      for (const rule of matched) {
        for (const [k, v] of Object.entries(rule.decls)) {
          if (k.startsWith('--')) vars[k] = v
          else merged[k] = v
        }
      }
      const inline = parseDecls(node.attributes.get('style') ?? '')
      for (const [k, v] of Object.entries(inline)) {
        if (k.startsWith('--')) vars[k] = v
        else merged[k] = v
      }
      for (const [k, v] of Object.entries(merged))
        if (v.includes('var(')) merged[k] = resolveVars(v, vars)
      styles.set(node, merged)
      varsByNode.set(node, vars)
      for (const child of node.children) visit(child, merged, vars)
      return
    }
    for (const child of node.children) visit(child, parentStyle, parentVars)
  }

  visit(doc, { color: '#000000', 'font-size': '16px', visibility: 'visible' }, {})
  return styles
}

function parseLength(
  raw: string | undefined,
  fallback: number,
  basis: number,
  viewport: { height: number; width: number },
): number {
  if (!raw) return fallback
  const s = raw.trim().toLowerCase()
  const pct = /^(-?\d+(?:\.\d+)?)%$/.exec(s)
  if (pct) return (Number(pct[1]) * basis) / 100
  const vw = /^(-?\d+(?:\.\d+)?)vw$/.exec(s)
  if (vw) return (Number(vw[1]) * viewport.width) / 100
  const vh = /^(-?\d+(?:\.\d+)?)vh$/.exec(s)
  if (vh) return (Number(vh[1]) * viewport.height) / 100
  const em = /^(-?\d+(?:\.\d+)?)(?:r?em)$/.exec(s)
  if (em) return Number(em[1]) * 16
  const num = /(-?\d+(?:\.\d+)?)/.exec(s)
  return num ? Number(num[1]) : fallback
}

function parseBoxEdges(
  style: Record<string, string>,
  prefix: 'margin' | 'padding',
  basis: number,
  viewport: { height: number; width: number },
): { bottom: number; left: number; right: number; top: number } {
  const short = (style[prefix] ?? '').trim().split(/\s+/).filter(Boolean)
  const s0 = short[0] ? parseLength(short[0], 0, basis, viewport) : 0
  const s1 = short[1] ? parseLength(short[1], s0, basis, viewport) : s0
  const s2 = short[2] ? parseLength(short[2], s0, basis, viewport) : s0
  const s3 = short[3] ? parseLength(short[3], s1, basis, viewport) : s1
  return {
    bottom: parseLength(style[prefix + '-bottom'], s2, basis, viewport),
    left: parseLength(style[prefix + '-left'], s3, basis, viewport),
    right: parseLength(style[prefix + '-right'], s1, basis, viewport),
    top: parseLength(style[prefix + '-top'], s0, basis, viewport),
  }
}

export function computeLayout(
  doc: VirtualNode,
  viewport: { height: number; width: number },
  styles?: Map<VirtualNode, Record<string, string>>,
): Map<VirtualNode, LayoutBox> {
  const computed = styles ?? computeStyles(doc)
  const boxes = new Map<VirtualNode, LayoutBox>()

  const layoutNode = (
    el: VirtualNode,
    originX: number,
    originY: number,
    availW: number,
    availH: number,
  ): LayoutBox => {
    const st = computed.get(el) ?? {}
    if (
      el.attributes.has('hidden') ||
      st['display'] === 'none' ||
      (el.tag === 'input' && el.attributes.get('type') === 'hidden')
    )
      return { height: 0, width: 0, x: originX, y: originY }

    const margin = parseBoxEdges(st, 'margin', availW, viewport)
    const padding = parseBoxEdges(st, 'padding', availW, viewport)
    const position = st['position'] ?? 'static'
    const display = st['display'] ?? (el.tag === 'span' || el.tag === 'a' ? 'inline' : 'block')

    let x = originX + margin.left
    let y = originY + margin.top
    if (position === 'absolute' || position === 'fixed') {
      const baseX = position === 'fixed' ? 0 : originX
      const baseY = position === 'fixed' ? 0 : originY
      if (st['left'] !== undefined) x = baseX + parseLength(st['left'], 0, availW, viewport)
      if (st['top'] !== undefined) y = baseY + parseLength(st['top'], 0, availH, viewport)
    } else if (position === 'relative') {
      if (st['left'] !== undefined) x += parseLength(st['left'], 0, availW, viewport)
      if (st['top'] !== undefined) y += parseLength(st['top'], 0, availH, viewport)
    }

    const attrW = el.attributes.get('width')
    const attrH = el.attributes.get('height')
    const textLen = textOf(el).trim().length
    const shrinkTag =
      display === 'inline' ||
      display === 'inline-block' ||
      el.tag === 'button' ||
      el.tag === 'input' ||
      el.tag === 'span' ||
      el.tag === 'a' ||
      el.tag === 'label'
    const defaultW =
      el.kind === 'document' || el.tag === 'html' || el.tag === 'body'
        ? viewport.width
        : shrinkTag
          ? Math.min(availW, Math.max(40, textLen * 8 + 16))
          : availW
    let width = parseLength(st['width'] ?? attrW, defaultW, availW, viewport)
    if (st['min-width']) width = Math.max(width, parseLength(st['min-width'], 0, availW, viewport))
    if (st['max-width'])
      width = Math.min(width, parseLength(st['max-width'], width, availW, viewport))

    const innerX = x + padding.left
    const innerY = y + padding.top
    const innerW = Math.max(0, width - padding.left - padding.right)
    const gap = parseLength(st['gap'] ?? st['column-gap'] ?? st['row-gap'], 0, innerW, viewport)
    const childElements = el.children.filter(
      (c) =>
        c.kind === 'element' &&
        c.tag !== 'head' &&
        c.tag !== 'script' &&
        c.tag !== 'style' &&
        c.tag !== 'meta' &&
        c.tag !== 'link' &&
        c.tag !== 'title',
    )

    let contentH = 0
    if (display === 'flex' && (st['flex-direction'] ?? 'row').startsWith('row')) {
      let cx = innerX
      let maxH = 0
      const slotW = childElements.length
        ? Math.max(0, (innerW - gap * (childElements.length - 1)) / childElements.length)
        : innerW
      for (const child of childElements) {
        const cb = layoutNode(child, cx, innerY, slotW, availH)
        cx += cb.width + gap
        if (cb.height > maxH) maxH = cb.height
      }
      contentH = maxH
    } else if (display === 'grid') {
      const colSpec = (st['grid-template-columns'] ?? '').trim()
      const cols = Math.max(
        1,
        /^repeat\(\s*(\d+)/i.exec(colSpec)?.[1]
          ? Number(/^repeat\(\s*(\d+)/i.exec(colSpec)![1])
          : colSpec
            ? colSpec.split(/\s+/).length
            : 1,
      )
      const colW = Math.max(0, (innerW - gap * (cols - 1)) / cols)
      let cy = innerY
      for (let i = 0; i < childElements.length; i += cols) {
        let rowH = 0
        for (let c = 0; c < cols && i + c < childElements.length; c++) {
          const cb = layoutNode(childElements[i + c]!, innerX + c * (colW + gap), cy, colW, availH)
          if (cb.height > rowH) rowH = cb.height
        }
        cy += rowH + gap
      }
      contentH = Math.max(0, cy - innerY - (childElements.length ? gap : 0))
    } else {
      let cy = innerY
      for (const child of childElements) {
        const cb = layoutNode(child, innerX, cy, innerW, availH)
        const childSt = computed.get(child) ?? {}
        if (childSt['position'] !== 'absolute' && childSt['position'] !== 'fixed')
          cy += cb.height + gap
      }
      contentH = Math.max(0, cy - innerY)
    }

    const defaultH =
      el.kind === 'document' || el.tag === 'html' || el.tag === 'body'
        ? Math.max(viewport.height, contentH + padding.top + padding.bottom)
        : Math.max(24, contentH + padding.top + padding.bottom)
    let height = parseLength(st['height'] ?? attrH, defaultH, availH, viewport)
    if (st['min-height'])
      height = Math.max(height, parseLength(st['min-height'], 0, availH, viewport))
    if (st['max-height'])
      height = Math.min(height, parseLength(st['max-height'], height, availH, viewport))

    const box: LayoutBox = { height, width, x, y }
    boxes.set(el, box)
    return box
  }

  const bodyEl = walk(doc).find((e) => e.tag === 'body')
  layoutNode(bodyEl ?? doc, 0, 0, viewport.width, viewport.height)
  return boxes
}

function isElementVisible(
  el: VirtualNode,
  styles?: Map<VirtualNode, Record<string, string>>,
): boolean {
  let cur: VirtualNode | null = el
  while (cur && cur.kind === 'element') {
    if (cur.attributes.has('hidden')) return false
    const st = styles?.get(cur) ?? parseDecls(cur.attributes.get('style') ?? '')
    if (st['display'] === 'none' || st['visibility'] === 'hidden' || st['opacity'] === '0')
      return false
    if (cur.tag === 'input' && cur.attributes.get('type') === 'hidden') return false
    cur = cur.parent
  }
  return true
}

function parseColor(raw: string | undefined): readonly [number, number, number] | null {
  if (!raw) return null
  const s = raw.trim().toLowerCase()
  if (Object.hasOwn(namedColors, s)) return namedColors[s]!
  const hex6 = /^#([0-9a-f]{6})$/.exec(s)
  if (hex6) {
    const h = hex6[1]!
    return [parseInt(h.slice(0, 2), 16), parseInt(h.slice(2, 4), 16), parseInt(h.slice(4, 6), 16)]
  }
  const hex3 = /^#([0-9a-f]{3})$/.exec(s)
  if (hex3) {
    const h = hex3[1]!
    return [parseInt(h[0]! + h[0]!, 16), parseInt(h[1]! + h[1]!, 16), parseInt(h[2]! + h[2]!, 16)]
  }
  const rgb = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/.exec(s)
  if (rgb)
    return [
      Math.min(255, Number(rgb[1])),
      Math.min(255, Number(rgb[2])),
      Math.min(255, Number(rgb[3])),
    ]
  return null
}

function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff
  for (const b of bytes) {
    crc ^= b
    for (let k = 0; k < 8; k++) crc = crc & 1 ? 0xedb88320 ^ (crc >>> 1) : crc >>> 1
  }
  return (crc ^ 0xffffffff) >>> 0
}

function adler32(bytes: Uint8Array): number {
  let a = 1
  let b = 0
  for (const byte of bytes) {
    a = (a + byte) % 65521
    b = (b + a) % 65521
  }
  return ((b << 16) | a) >>> 0
}

function pngChunk(type: string, data: Uint8Array): Uint8Array {
  const out = new Uint8Array(12 + data.length)
  const view = new DataView(out.buffer)
  view.setUint32(0, data.length)
  for (let i = 0; i < 4; i++) out[4 + i] = type.charCodeAt(i)
  out.set(data, 8)
  view.setUint32(8 + data.length, crc32(out.subarray(4, 8 + data.length)))
  return out
}

function zlibStored(raw: Uint8Array): Uint8Array {
  const blocks: Uint8Array[] = [new Uint8Array([0x78, 0x01])]
  let offset = 0
  while (offset < raw.length) {
    const chunkLen = Math.min(65535, raw.length - offset)
    const isLast = offset + chunkLen >= raw.length ? 1 : 0
    const hdr = new Uint8Array(5)
    hdr[0] = isLast
    hdr[1] = chunkLen & 0xff
    hdr[2] = (chunkLen >>> 8) & 0xff
    hdr[3] = ~chunkLen & 0xff
    hdr[4] = (~chunkLen >>> 8) & 0xff
    blocks.push(hdr, raw.subarray(offset, offset + chunkLen))
    offset += chunkLen
  }
  const adler = new Uint8Array(4)
  new DataView(adler.buffer).setUint32(0, adler32(raw))
  blocks.push(adler)
  const total = blocks.reduce((s, b) => s + b.length, 0)
  const out = new Uint8Array(total)
  let pos = 0
  for (const b of blocks) {
    out.set(b, pos)
    pos += b.length
  }
  return out
}

async function zlibDeflate(raw: Uint8Array): Promise<Uint8Array> {
  if (typeof CompressionStream === 'function') {
    try {
      const stream = new Response(raw as unknown as BodyInit).body!.pipeThrough(
        new CompressionStream('deflate') as unknown as TransformStream<Uint8Array, Uint8Array>,
      )
      return new Uint8Array(await new Response(stream).arrayBuffer())
    } catch {}
  }
  return zlibStored(raw)
}

export async function renderScreenshot(
  doc: VirtualNode,
  viewport: { height: number; width: number },
): Promise<Uint8Array> {
  const vw = Math.max(1, Math.min(viewport.width, 1280))
  const vh = Math.max(1, Math.min(viewport.height, 720))
  const scale = vw * vh > 320 * 240 ? 4 : 1
  const pw = Math.max(1, Math.floor(vw / scale))
  const ph = Math.max(1, Math.floor(vh / scale))
  const pixels = new Uint8Array(pw * ph * 3)
  pixels.fill(255)

  const styles = computeStyles(doc)
  const boxes = computeLayout(doc, viewport, styles)
  const fillRect = (
    x: number,
    y: number,
    w: number,
    h: number,
    rgb: readonly [number, number, number],
  ) => {
    const x0 = Math.max(0, Math.min(pw, Math.floor(x / scale)))
    const y0 = Math.max(0, Math.min(ph, Math.floor(y / scale)))
    const x1 = Math.max(x0, Math.min(pw, Math.ceil((x + w) / scale)))
    const y1 = Math.max(y0, Math.min(ph, Math.ceil((y + h) / scale)))
    for (let yy = y0; yy < y1; yy++) {
      const row = yy * pw * 3
      for (let xx = x0; xx < x1; xx++) {
        const at = row + xx * 3
        pixels[at] = rgb[0]
        pixels[at + 1] = rgb[1]
        pixels[at + 2] = rgb[2]
      }
    }
  }

  for (const el of walk(doc)) {
    if (!isElementVisible(el, styles)) continue
    const st = styles.get(el) ?? {}
    const box = boxes.get(el)
    if (!box) continue
    const bg = parseColor(st['background-color'] ?? st['background'] ?? el.attributes.get('fill'))
    if (bg) fillRect(box.x, box.y, box.width, box.height, bg)
    if (el.tag === 'circle') {
      const cx = Number(el.attributes.get('cx') ?? 0)
      const cy = Number(el.attributes.get('cy') ?? 0)
      const r = Number(el.attributes.get('r') ?? 0)
      const fill = parseColor(el.attributes.get('fill') ?? st['fill'])
      if (fill && r > 0) fillRect(cx - r, cy - r, r * 2, r * 2, fill)
    }
  }

  const stride = pw * 3
  const raw = new Uint8Array((stride + 1) * ph)
  for (let y = 0; y < ph; y++) {
    raw[y * (stride + 1)] = 0
    raw.set(pixels.subarray(y * stride, (y + 1) * stride), y * (stride + 1) + 1)
  }

  const compressed = await zlibDeflate(raw)
  const ihdr = new Uint8Array(13)
  const iv = new DataView(ihdr.buffer)
  iv.setUint32(0, pw)
  iv.setUint32(4, ph)
  ihdr[8] = 8
  ihdr[9] = 2
  const sig = new Uint8Array([137, 80, 78, 71, 13, 10, 26, 10])
  const chunks = [
    sig,
    pngChunk('IHDR', ihdr),
    pngChunk('IDAT', compressed),
    pngChunk('IEND', new Uint8Array()),
  ]
  const out = new Uint8Array(chunks.reduce((s, c) => s + c.length, 0))
  let at = 0
  for (const c of chunks) {
    out.set(c, at)
    at += c.length
  }
  return out
}

function normScheme(raw: string): string {
  const text = decodeEntities(raw)
  let out = ''
  for (let i = 0; i < text.length; i++) if (text.charCodeAt(i) > 0x20) out += text[i]!
  return out.toLowerCase()
}

function decodeDataHtml(url: string): string | undefined {
  if (!url.toLowerCase().startsWith('data:')) return undefined
  const comma = url.indexOf(',')
  if (comma < 0) return undefined
  const meta = url.slice(5, comma).toLowerCase()
  if (!meta.includes('text/html') && !meta.includes('image/svg+xml')) return undefined
  const payload = url.slice(comma + 1)
  try {
    return meta.includes(';base64')
      ? decode(fromBase64(payload.replace(/\s+/g, '')))
      : decodeURIComponent(payload)
  } catch {
    return undefined
  }
}

export const pythonPackage: Python.Package = {
  files: Object.fromEntries(
    PlaywrightPython.files.filter((entry) => !entry[0].includes('.dist-info/')),
  ),
  name: 'playwright',
  summary: 'Embedded headless Playwright browser for Python',
  version: '1.52.0',
}

export function pythonFiles(): readonly (readonly [relativePath: string, content: string])[] {
  return PlaywrightPython.files
}

export function createPlaywright(options: BrowserOptions = {}) {
  const createPage = (
    contextOptions: {
      baseURL?: string | undefined
      cookies?: Record<string, unknown>[] | undefined
      initScripts?: string[] | undefined
      routes?:
        | {
            handler: (route: unknown) => Promise<void> | void
            pattern: RegExp | string
          }[]
        | undefined
      viewport?: { height: number; width: number } | undefined
    } = {},
  ) => {
    let doc = parseHtml('<html><head></head><body></body></html>')
    let frameDocs: VirtualNode[] = []
    let currentUrl = 'about:blank'
    const history: string[] = ['about:blank']
    let historyIdx = 0
    let viewport = contextOptions.viewport
      ? { height: contextOptions.viewport.height, width: contextOptions.viewport.width }
      : { height: 720, width: 1280 }
    const consoleLogs: { text: () => string; type: () => string }[] = []
    const dialogs: {
      accept: () => Promise<void>
      dismiss: () => Promise<void>
      message: () => string
      type: () => string
    }[] = []
    const listeners = new Map<string, ((arg: unknown) => unknown)[]>()
    const routes = [...(contextOptions.routes ?? [])]
    const initScripts = [...(contextOptions.initScripts ?? [])]
    const exposed = new Map<string, (...args: unknown[]) => unknown>()
    const storage = new Map<string, string>()
    const sessionStore = new Map<string, string>()
    const windowState: Record<string, unknown> = {}

    const emit = (name: string, payload: unknown) => {
      for (const fn of (listeners.get(name) ?? []).slice()) void fn(payload)
    }

    const wrapElement = (el: VirtualNode): Record<string, unknown> => {
      const styleProxy = new Proxy<Record<string, string>>(
        {},
        {
          get: (_t, prop) => {
            if (typeof prop !== 'string') return undefined
            const cssKey = prop.replace(/[A-Z]/g, (m) => '-' + m.toLowerCase())
            return parseDecls(el.attributes.get('style') ?? '')[cssKey] ?? ''
          },
          set: (_t, prop, value) => {
            if (typeof prop !== 'string') return true
            const cssKey = prop.replace(/[A-Z]/g, (m) => '-' + m.toLowerCase())
            const decls = parseDecls(el.attributes.get('style') ?? '')
            if (value === '' || value === null || value === undefined) delete decls[cssKey]
            else decls[cssKey] = String(value)
            el.attributes.set(
              'style',
              Object.entries(decls)
                .map((e) => e[0] + ': ' + e[1])
                .join('; '),
            )
            return true
          },
        },
      )

      const datasetProxy = new Proxy<Record<string, string>>(
        {},
        {
          get: (_t, prop) => {
            if (typeof prop !== 'string') return undefined
            const attr = 'data-' + prop.replace(/[A-Z]/g, (m) => '-' + m.toLowerCase())
            return el.attributes.get(attr)
          },
          set: (_t, prop, value) => {
            if (typeof prop !== 'string') return true
            const attr = 'data-' + prop.replace(/[A-Z]/g, (m) => '-' + m.toLowerCase())
            el.attributes.set(attr, String(value))
            return true
          },
        },
      )

      const classList = {
        add: (...names: string[]) => {
          const cur = new Set((el.attributes.get('class') ?? '').split(/\s+/).filter(Boolean))
          for (const n of names) cur.add(n)
          el.attributes.set('class', [...cur].join(' '))
        },
        contains: (name: string) =>
          (el.attributes.get('class') ?? '').split(/\s+/).filter(Boolean).includes(name),
        remove: (...names: string[]) => {
          const cur = new Set((el.attributes.get('class') ?? '').split(/\s+/).filter(Boolean))
          for (const n of names) cur.delete(n)
          el.attributes.set('class', [...cur].join(' '))
        },
        toggle: (name: string, force?: boolean) => {
          const cur = new Set((el.attributes.get('class') ?? '').split(/\s+/).filter(Boolean))
          const has = cur.has(name)
          const want = force === undefined ? !has : Boolean(force)
          if (want) cur.add(name)
          else cur.delete(name)
          el.attributes.set('class', [...cur].join(' '))
          return want
        },
      }

      const api: Record<string, unknown> = {
        __node: el,
        addEventListener: (type: string, fn: (event: Record<string, unknown>) => unknown) => {
          const list = el.listeners.get(type) ?? []
          list.push(fn)
          el.listeners.set(type, list)
        },
        append: (...items: unknown[]) => {
          for (const item of items) {
            if (typeof item === 'string') appendChild(el, createNode('text', '#text', item))
            else if (item && typeof item === 'object' && '__node' in item)
              appendChild(el, (item as { __node: VirtualNode }).__node)
          }
        },
        appendChild: (child: Record<string, unknown>) => {
          const raw = (child['__node'] as VirtualNode | undefined) ?? createNode('element', 'div')
          appendChild(el, raw)
          return child
        },
        blur: () => void triggerEvent(el, 'blur'),
        classList,
        click: () => void triggerEvent(el, 'click'),
        cloneNode: (deep = false) => {
          const html = serializeHtml(el)
          const parsed = parseHtml(html)
          const copy = parsed.children[0] ?? createNode(el.kind, el.tag, el.text)
          if (!deep) copy.children = []
          return wrapElement(copy)
        },
        closest: (sel: string) => {
          let cur: VirtualNode | null = el
          while (cur && cur.kind === 'element') {
            if (matchesChain(cur, sel)) return wrapElement(cur)
            cur = cur.parent
          }
          return null
        },
        dataset: datasetProxy,
        dispatchEvent: (ev: Record<string, unknown>) => {
          void triggerEvent(el, String(ev['type'] ?? ''))
          return true
        },
        focus: () => void triggerEvent(el, 'focus'),
        getAttribute: (name: string) => el.attributes.get(name.toLowerCase()) ?? null,
        getBoundingClientRect: () => {
          const styles = computeStyles(doc)
          const boxes = computeLayout(doc, viewport, styles)
          const b = boxes.get(el) ?? { height: 0, width: 0, x: 0, y: 0 }
          return {
            bottom: b.y + b.height,
            height: b.height,
            left: b.x,
            right: b.x + b.width,
            top: b.y,
            width: b.width,
            x: b.x,
            y: b.y,
          }
        },
        getContext: (kind: string) => {
          if (el.tag !== 'canvas' || kind !== '2d') return null
          const ops: unknown[] = []
          return {
            arc: (...a: unknown[]) => ops.push(['arc', ...a]),
            beginPath: () => ops.push(['beginPath']),
            clearRect: (...a: unknown[]) => ops.push(['clearRect', ...a]),
            closePath: () => ops.push(['closePath']),
            fill: () => ops.push(['fill']),
            fillRect: (...a: unknown[]) => ops.push(['fillRect', ...a]),
            fillStyle: '#000000',
            fillText: (...a: unknown[]) => ops.push(['fillText', ...a]),
            font: '16px sans-serif',
            lineTo: (...a: unknown[]) => ops.push(['lineTo', ...a]),
            measureText: (t: string) => ({ width: String(t).length * 8 }),
            moveTo: (...a: unknown[]) => ops.push(['moveTo', ...a]),
            ops,
            restore: () => ops.push(['restore']),
            save: () => ops.push(['save']),
            stroke: () => ops.push(['stroke']),
            strokeRect: (...a: unknown[]) => ops.push(['strokeRect', ...a]),
            strokeStyle: '#000000',
          }
        },
        hasAttribute: (name: string) => el.attributes.has(name.toLowerCase()),
        insertBefore: (child: Record<string, unknown>, ref: Record<string, unknown> | null) => {
          const raw = (child['__node'] as VirtualNode | undefined) ?? createNode('element', 'div')
          const refRaw = ref ? (ref['__node'] as VirtualNode | undefined) : undefined
          const idx = refRaw ? el.children.indexOf(refRaw) : -1
          if (idx < 0) appendChild(el, raw)
          else {
            raw.parent = el
            el.children.splice(idx, 0, raw)
          }
          return child
        },
        matches: (sel: string) => matchesChain(el, sel),
        prepend: (...items: unknown[]) => {
          for (const item of items.reverse()) {
            const raw =
              typeof item === 'string'
                ? createNode('text', '#text', item)
                : ((item as { __node?: VirtualNode }).__node ?? createNode('element', 'div'))
            raw.parent = el
            el.children.unshift(raw)
          }
        },
        querySelector: (sel: string) => {
          const hit = queryAll(el, sel)[0]
          return hit ? wrapElement(hit) : null
        },
        querySelectorAll: (sel: string) => queryAll(el, sel).map(wrapElement),
        remove: () => {
          if (!el.parent) return
          const idx = el.parent.children.indexOf(el)
          if (idx >= 0) el.parent.children.splice(idx, 1)
          el.parent = null
        },
        removeAttribute: (name: string) => el.attributes.delete(name.toLowerCase()),
        removeChild: (child: Record<string, unknown>) => {
          const raw = child['__node'] as VirtualNode | undefined
          if (raw) {
            const idx = el.children.indexOf(raw)
            if (idx >= 0) el.children.splice(idx, 1)
            raw.parent = null
          }
          return child
        },
        removeEventListener: (type: string, fn: (event: Record<string, unknown>) => unknown) => {
          const list = el.listeners.get(type)
          if (!list) return
          const idx = list.indexOf(fn)
          if (idx >= 0) list.splice(idx, 1)
        },
        setAttribute: (name: string, val: unknown) => {
          const key = name.toLowerCase()
          el.attributes.set(key, String(val))
          if (key === 'value') el.value = String(val)
          if (key === 'checked') el.checked = true
        },
        style: styleProxy,
      }

      Object.defineProperties(api, {
        checked: {
          get: () => el.checked,
          set: (v: unknown) => {
            el.checked = Boolean(v)
          },
        },
        childNodes: { get: () => el.children.map(wrapElement) },
        children: {
          get: () => el.children.filter((c) => c.kind === 'element').map(wrapElement),
        },
        className: {
          get: () => el.attributes.get('class') ?? '',
          set: (v: unknown) => el.attributes.set('class', String(v)),
        },
        clientHeight: {
          get: () => (api['getBoundingClientRect'] as () => LayoutBox)().height,
        },
        clientWidth: {
          get: () => (api['getBoundingClientRect'] as () => LayoutBox)().width,
        },
        disabled: {
          get: () => el.attributes.has('disabled'),
          set: (v: unknown) => {
            if (v) el.attributes.set('disabled', '')
            else el.attributes.delete('disabled')
          },
        },
        firstElementChild: {
          get: () => {
            const hit = el.children.find((c) => c.kind === 'element')
            return hit ? wrapElement(hit) : null
          },
        },
        href: {
          get: () => el.attributes.get('href') ?? '',
          set: (v: unknown) => el.attributes.set('href', String(v)),
        },
        id: {
          get: () => el.attributes.get('id') ?? '',
          set: (v: unknown) => el.attributes.set('id', String(v)),
        },
        innerHTML: {
          get: () => el.children.map(serializeHtml).join(''),
          set: (v: unknown) => {
            el.children = []
            const parsed = parseHtml(String(v))
            for (const c of parsed.children) appendChild(el, c)
          },
        },
        innerText: {
          get: () => textOf(el),
          set: (v: unknown) => {
            el.children = [createNode('text', '#text', String(v))]
          },
        },
        lastElementChild: {
          get: () => {
            const elems = el.children.filter((c) => c.kind === 'element')
            return elems.length ? wrapElement(elems.at(-1)!) : null
          },
        },
        nodeName: { get: () => (el.kind === 'element' ? el.tag.toUpperCase() : el.tag) },
        nodeType: { get: () => (el.kind === 'element' ? 1 : el.kind === 'text' ? 3 : 9) },
        offsetHeight: {
          get: () => (api['getBoundingClientRect'] as () => LayoutBox)().height,
        },
        offsetWidth: {
          get: () => (api['getBoundingClientRect'] as () => LayoutBox)().width,
        },
        outerHTML: { get: () => serializeHtml(el) },
        parentElement: {
          get: () => (el.parent?.kind === 'element' ? wrapElement(el.parent) : null),
        },
        parentNode: { get: () => (el.parent ? wrapElement(el.parent) : null) },
        src: {
          get: () => el.attributes.get('src') ?? '',
          set: (v: unknown) => el.attributes.set('src', String(v)),
        },
        tagName: { get: () => el.tag.toUpperCase() },
        textContent: {
          get: () => textOf(el),
          set: (v: unknown) => {
            el.children = [createNode('text', '#text', String(v))]
          },
        },
        value: {
          get: () => el.value,
          set: (v: unknown) => {
            el.value = String(v)
            el.attributes.set('value', el.value)
          },
        },
      })
      return api
    }

    const makeGlobals = (): Record<string, unknown> => {
      const documentObj: Record<string, unknown> = {
        addEventListener: (type: string, fn: (event: Record<string, unknown>) => unknown) => {
          const list = doc.listeners.get(type) ?? []
          list.push(fn)
          doc.listeners.set(type, list)
        },
        cookie: '',
        createDocumentFragment: () => wrapElement(createNode('document', '#document-fragment')),
        createElement: (tag: string) => wrapElement(createNode('element', tag)),
        createElementNS: (_ns: string, tag: string) => wrapElement(createNode('element', tag)),
        createTextNode: (t: string) => wrapElement(createNode('text', '#text', String(t))),
        dispatchEvent: (ev: Record<string, unknown>) => {
          const t = String(ev['type'] ?? '')
          for (const fn of doc.listeners.get(t) ?? []) void fn(ev)
          return true
        },
        fonts: { ready: Promise.resolve() },
        getElementById: (id: string) => {
          const hit = walk(doc).find((el) => el.attributes.get('id') === id)
          return hit ? wrapElement(hit) : null
        },
        getElementsByClassName: (cls: string) =>
          walk(doc)
            .filter((el) => (el.attributes.get('class') ?? '').split(/\s+/).includes(cls))
            .map(wrapElement),
        getElementsByTagName: (tag: string) =>
          walk(doc)
            .filter((el) => tag === '*' || el.tag === tag.toLowerCase())
            .map(wrapElement),
        querySelector: (sel: string) => {
          const hit = queryAll(doc, sel)[0]
          return hit ? wrapElement(hit) : null
        },
        querySelectorAll: (sel: string) => queryAll(doc, sel).map(wrapElement),
        readyState: 'complete',
        removeEventListener: (type: string, fn: (event: Record<string, unknown>) => unknown) => {
          const list = doc.listeners.get(type)
          if (!list) return
          const idx = list.indexOf(fn)
          if (idx >= 0) list.splice(idx, 1)
        },
        write: (html: string) => {
          const body = walk(doc).find((el) => el.tag === 'body') ?? doc
          const parsed = parseHtml(String(html))
          for (const c of parsed.children) appendChild(body, c)
        },
        writeln: (html: string) => {
          const body = walk(doc).find((el) => el.tag === 'body') ?? doc
          const parsed = parseHtml(String(html) + '\n')
          for (const c of parsed.children) appendChild(body, c)
        },
      }

      Object.defineProperties(documentObj, {
        body: {
          get: () => wrapElement(walk(doc).find((el) => el.tag === 'body') ?? doc),
        },
        documentElement: {
          get: () => wrapElement(walk(doc).find((el) => el.tag === 'html') ?? doc),
        },
        head: {
          get: () => wrapElement(walk(doc).find((el) => el.tag === 'head') ?? doc),
        },
        title: {
          get: () => {
            const t = walk(doc).find((el) => el.tag === 'title')
            return t ? textOf(t) : ''
          },
          set: (v: unknown) => {
            let t = walk(doc).find((el) => el.tag === 'title')
            if (!t) {
              t = createNode('element', 'title')
              appendChild(walk(doc).find((el) => el.tag === 'head') ?? doc, t)
            }
            t.children = [createNode('text', '#text', String(v))]
          },
        },
      })

      const recordDialog = (type: string, msg: unknown) => {
        const entry = {
          accept: async () => {},
          dismiss: async () => {},
          message: () => String(msg ?? ''),
          type: () => type,
        }
        dialogs.push(entry)
        emit('dialog', entry)
      }

      const consoleObj = {
        debug: (...args: unknown[]) => {
          const entry = { text: () => args.map(String).join(' '), type: () => 'debug' }
          consoleLogs.push(entry)
          emit('console', entry)
        },
        error: (...args: unknown[]) => {
          const entry = { text: () => args.map(String).join(' '), type: () => 'error' }
          consoleLogs.push(entry)
          emit('console', entry)
        },
        info: (...args: unknown[]) => {
          const entry = { text: () => args.map(String).join(' '), type: () => 'info' }
          consoleLogs.push(entry)
          emit('console', entry)
        },
        log: (...args: unknown[]) => {
          const entry = { text: () => args.map(String).join(' '), type: () => 'log' }
          consoleLogs.push(entry)
          emit('console', entry)
        },
        warn: (...args: unknown[]) => {
          const entry = { text: () => args.map(String).join(' '), type: () => 'warning' }
          consoleLogs.push(entry)
          emit('console', entry)
        },
      }

      const mkStorage = (map: Map<string, string>) => ({
        clear: () => map.clear(),
        getItem: (k: string) => map.get(String(k)) ?? null,
        key: (i: number) => [...map.keys()][i] ?? null,
        get length() {
          return map.size
        },
        removeItem: (k: string) => map.delete(String(k)),
        setItem: (k: string, v: string) => map.set(String(k), String(v)),
      })

      const makeEventCtor = () =>
        function (type: string, init: Record<string, unknown> = {}) {
          return {
            bubbles: Boolean(init['bubbles']),
            cancelable: Boolean(init['cancelable']),
            defaultPrevented: false,
            detail: init['detail'],
            preventDefault() {
              this.defaultPrevented = true
            },
            stopPropagation() {},
            type,
          }
        }

      const EventCtor = makeEventCtor()

      const globals: Record<string, unknown> = {
        ...windowState,
        ...Object.fromEntries(exposed),
        CustomEvent: EventCtor,
        DOMParser: function () {
          return { parseFromString: (html: string) => wrapElement(parseHtml(html)) }
        },
        Event: EventCtor,
        KeyboardEvent: EventCtor,
        MouseEvent: EventCtor,
        XMLSerializer: function () {
          return {
            serializeToString: (n: { __node?: VirtualNode }) =>
              n.__node ? serializeHtml(n.__node) : '',
          }
        },
        alert: (m: unknown) => recordDialog('alert', m),
        confirm: (m: unknown) => {
          recordDialog('confirm', m)
          return true
        },
        console: consoleObj,
        devicePixelRatio: 1,
        document: documentObj,
        fetch: (input: RequestInfo | URL, init?: RequestInit) => {
          const fn = options.fetch
          return !fn || fn === globalThis.fetch ? globalThis.fetch(input, init) : fn(input, init)
        },
        getComputedStyle: (wrapped: { __node?: VirtualNode }) => {
          const styles = computeStyles(doc)
          const st = wrapped?.__node ? (styles.get(wrapped.__node) ?? {}) : {}
          return new Proxy(st, {
            get: (target, prop) => {
              if (prop === 'getPropertyValue') return (k: string) => target[k.toLowerCase()] ?? ''
              if (typeof prop !== 'string') return undefined
              const cssKey = prop.replace(/[A-Z]/g, (m) => '-' + m.toLowerCase())
              return target[prop] ?? target[cssKey] ?? ''
            },
          })
        },
        history: {
          back: () => {},
          forward: () => {},
          get length() {
            return history.length
          },
          pushState: (_s: unknown, _t: string, url?: string) => {
            if (url) currentUrl = url
          },
          replaceState: (_s: unknown, _t: string, url?: string) => {
            if (url) currentUrl = url
          },
        },
        innerHeight: viewport.height,
        innerWidth: viewport.width,
        localStorage: mkStorage(storage),
        location: {
          get href() {
            return currentUrl
          },
          set href(next: string) {
            currentUrl = String(next)
          },
        },
        matchMedia: (query: string) => ({
          addEventListener: () => {},
          matches: false,
          media: query,
          removeEventListener: () => {},
        }),
        navigator: {
          language: 'en-US',
          languages: ['en-US'],
          platform: 'Linux x86_64',
          userAgent: 'Mozilla/5.0 (X11; Linux x86_64) HeadlessChrome/136.0.0.0',
        },
        prompt: (m: unknown) => {
          recordDialog('prompt', m)
          return ''
        },
        requestAnimationFrame: (fn: (ts: number) => unknown) => {
          if (typeof fn === 'function') void fn(performance.now())
          return 0
        },
        sessionStorage: mkStorage(sessionStore),
        setTimeout: (fn: () => unknown) => {
          if (typeof fn === 'function') void fn()
          return 0
        },
      }

      const win: Record<string, unknown> = new Proxy(windowState, {
        get: (target, prop) => {
          if (
            prop === 'window' ||
            prop === 'self' ||
            prop === 'top' ||
            prop === 'parent' ||
            prop === 'globalThis'
          )
            return win
          if (typeof prop === 'string' && prop in target) return target[prop]
          if (typeof prop === 'string' && prop in globals) return globals[prop]
          return undefined
        },
        set: (target, prop, value) => {
          if (typeof prop === 'string') target[prop] = value
          return true
        },
      })
      globals['window'] = win
      globals['self'] = win
      globals['top'] = win
      globals['parent'] = win
      globals['globalThis'] = win
      return globals
    }

    const runScript = async (code: string): Promise<unknown> => {
      const trimmed = code.trim()
      if (!trimmed) return undefined
      try {
        return (await Js.execute(trimmed, { globals: makeGlobals() })).value
      } catch (error) {
        emit('pageerror', error)
        return undefined
      }
    }

    const triggerEvent = async (el: VirtualNode, eventType: string) => {
      let stopped = false
      const targetWrapped = wrapElement(el)
      let cur: VirtualNode | null = el
      while (cur && cur.kind === 'element' && !stopped) {
        const attr = cur.attributes.get('on' + eventType)
        if (attr) await runScript(attr)
        const eventObj = {
          bubbles: true,
          currentTarget: wrapElement(cur),
          defaultPrevented: false,
          preventDefault() {
            this.defaultPrevented = true
          },
          stopPropagation() {
            stopped = true
          },
          target: targetWrapped,
          type: eventType,
        }
        for (const fn of (cur.listeners.get(eventType) ?? []).slice()) await fn(eventObj)
        cur = cur.parent
      }
      if (eventType === 'click') {
        for (const attr of ['href', 'formaction', 'action']) {
          const val = el.attributes.get(attr) ?? ''
          const norm = normScheme(val)
          if (norm.startsWith('javascript:') || norm.startsWith('vbscript:'))
            await runScript(decodeURIComponent(val.slice(val.indexOf(':') + 1)))
        }
      }
      if (eventType === 'submit') {
        const val = el.attributes.get('action') ?? ''
        const norm = normScheme(val)
        if (norm.startsWith('javascript:') || norm.startsWith('vbscript:'))
          await runScript(decodeURIComponent(val.slice(val.indexOf(':') + 1)))
      }
    }

    const runDocTree = async (targetDoc: VirtualNode, depth = 0): Promise<void> => {
      if (depth > 4) return
      for (const el of walk(targetDoc)) {
        if (el.tag === 'script') {
          if (el.attributes.has('src')) {
            const norm = normScheme(el.attributes.get('src') ?? '')
            if (norm.startsWith('javascript:'))
              await runScript(
                decodeURIComponent(
                  el.attributes.get('src')!.slice(el.attributes.get('src')!.indexOf(':') + 1),
                ),
              )
          } else {
            const type = (el.attributes.get('type') ?? '').toLowerCase()
            if (!type || type.includes('javascript') || type === 'module')
              await runScript(el.children.map((c) => c.text).join(''))
          }
        }
        for (const ev of autoEvents) {
          if (!el.attributes.has(ev)) continue
          if (ev === 'onerror' && el.tag === 'img') {
            const src = el.attributes.get('src') ?? ''
            if (src.startsWith('data:image/')) continue
          }
          await runScript(el.attributes.get(ev)!)
        }
        if (el.attributes.has('autofocus') && el.attributes.has('onfocus'))
          await runScript(el.attributes.get('onfocus')!)
        if (el.attributes.has('open') && el.attributes.has('ontoggle'))
          await runScript(el.attributes.get('ontoggle')!)
        if (el.tag === 'iframe' || el.tag === 'object' || el.tag === 'embed') {
          for (const attr of ['src', 'data']) {
            const val = el.attributes.get(attr) ?? ''
            const norm = normScheme(val)
            if (norm.startsWith('javascript:') || norm.startsWith('vbscript:'))
              await runScript(decodeURIComponent(val.slice(val.indexOf(':') + 1)))
            const decoded = decodeDataHtml(val)
            if (decoded !== undefined) {
              const sub = parseHtml(decoded)
              frameDocs.push(sub)
              await runDocTree(sub, depth + 1)
            }
          }
        }
        if (el.tag === 'iframe' && el.attributes.has('srcdoc')) {
          const sub = parseHtml(el.attributes.get('srcdoc')!)
          frameDocs.push(sub)
          await runDocTree(sub, depth + 1)
        }
        if (el.tag === 'svg' || el.tag === 'math') {
          for (const sub of walk(el)) {
            if (sub.tag === 'style') {
              const raw = sub.children.map((c) => c.text).join('')
              if (raw.includes('<')) await runDocTree(parseHtml(raw), depth + 1)
            }
          }
        }
      }
    }

    const runDocumentScripts = async () => {
      frameDocs = []
      for (const script of initScripts) await runScript(script)
      await runDocTree(doc, 0)
      for (const fn of doc.listeners.get('DOMContentLoaded') ?? [])
        await fn({ type: 'DOMContentLoaded' })
      emit('load', page)
    }

    const makeLocator = (resolveAll: () => VirtualNode[]) => {
      const loc = {
        all: async () => resolveAll().map((el) => makeLocator(() => [el])),
        boundingBox: async () => {
          const el = resolveAll()[0]
          const styles = computeStyles(doc)
          if (!el || !isElementVisible(el, styles)) return null
          const boxes = computeLayout(doc, viewport, styles)
          return boxes.get(el) ?? null
        },
        check: async () => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          el.checked = true
          await triggerEvent(el, 'change')
        },
        click: async () => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          if (el.tag === 'input' && el.attributes.get('type') === 'checkbox')
            el.checked = !el.checked
          await triggerEvent(el, 'click')
        },
        count: async () => resolveAll().length,
        dblclick: async () => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          await triggerEvent(el, 'dblclick')
        },
        fill: async (value: string) => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          el.value = value
          el.attributes.set('value', value)
          await triggerEvent(el, 'input')
          await triggerEvent(el, 'change')
        },
        filter: (opts: { hasText?: RegExp | string }) =>
          makeLocator(() =>
            resolveAll().filter((el) => {
              if (!opts.hasText) return true
              const t = textOf(el)
              return typeof opts.hasText === 'string'
                ? t.includes(opts.hasText)
                : opts.hasText.test(t)
            }),
          ),
        first: () => makeLocator(() => resolveAll().slice(0, 1)),
        focus: async () => {
          const el = resolveAll()[0]
          if (el) await triggerEvent(el, 'focus')
        },
        getAttribute: async (name: string) =>
          resolveAll()[0]?.attributes.get(name.toLowerCase()) ?? null,
        hover: async () => {
          const el = resolveAll()[0]
          if (el) await triggerEvent(el, 'mouseover')
        },
        innerHTML: async () => {
          const el = resolveAll()[0]
          return el ? el.children.map(serializeHtml).join('') : ''
        },
        innerText: async () => {
          const el = resolveAll()[0]
          return el ? textOf(el) : ''
        },
        inputValue: async () => resolveAll()[0]?.value ?? '',
        isChecked: async () => resolveAll()[0]?.checked ?? false,
        isDisabled: async () => resolveAll()[0]?.attributes.has('disabled') ?? false,
        isEnabled: async () => !(resolveAll()[0]?.attributes.has('disabled') ?? false),
        isHidden: async () => !(await loc.isVisible()),
        isVisible: async () => {
          const el = resolveAll()[0]
          return el ? isElementVisible(el, computeStyles(doc)) : false
        },
        last: () => makeLocator(() => resolveAll().slice(-1)),
        locator: (sub: string) =>
          makeLocator(() => resolveAll().flatMap((el) => queryAll(el, sub))),
        nth: (index: number) =>
          makeLocator(() => {
            const all = resolveAll()
            return all[index] ? [all[index]!] : []
          }),
        press: async (key: string) => {
          const el = resolveAll()[0]
          if (el) await triggerEvent(el, 'keydown')
          if (key === 'Enter' && el) await triggerEvent(el, 'submit')
        },
        selectOption: async (value: string) => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          el.value = value
          await triggerEvent(el, 'change')
        },
        textContent: async () => {
          const el = resolveAll()[0]
          return el ? textOf(el) : null
        },
        type: async (value: string) => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          el.value += value
          el.attributes.set('value', el.value)
          await triggerEvent(el, 'input')
        },
        uncheck: async () => {
          const el = resolveAll()[0]
          if (!el) throw new Error('locator matched no element')
          el.checked = false
          await triggerEvent(el, 'change')
        },
        waitFor: async () => {
          if (!resolveAll().length) throw new Error('locator timed out waiting for element')
        },
      }
      return loc
    }

    const resolveUrl = (raw: string): string => {
      if (
        raw === 'about:blank' ||
        raw.startsWith('data:') ||
        raw.startsWith('file://') ||
        raw.startsWith('http://') ||
        raw.startsWith('https://')
      )
        return raw
      if (contextOptions.baseURL) return new URL(raw, contextOptions.baseURL).href
      return raw
    }

    const navigate = async (rawUrl: string, pushHistory = true) => {
      const url = resolveUrl(rawUrl)
      currentUrl = url
      if (pushHistory) {
        history.length = historyIdx + 1
        history.push(url)
        historyIdx = history.length - 1
      }
      for (const r of routes) {
        const hit =
          typeof r.pattern === 'string'
            ? r.pattern === '**/*' || url.includes(r.pattern.replaceAll('**/*', ''))
            : r.pattern.test(url)
        if (hit) {
          let fulfilled: { body?: Uint8Array | string; status?: number } | undefined
          let aborted = false
          await r.handler({
            abort: async () => {
              aborted = true
            },
            continue: async () => {},
            fulfill: async (resp: { body?: Uint8Array | string; status?: number }) => {
              fulfilled = resp
            },
            request: () => ({
              method: () => 'GET',
              resourceType: () => 'document',
              url: () => url,
            }),
          })
          if (aborted) return { ok: () => false, status: () => 0, url: () => url }
          if (fulfilled) {
            const body =
              fulfilled.body instanceof Uint8Array ? decode(fulfilled.body) : (fulfilled.body ?? '')
            doc = parseHtml(body)
            await runDocumentScripts()
            return {
              ok: () => (fulfilled!.status ?? 200) < 400,
              status: () => fulfilled!.status ?? 200,
              text: async () => body,
              url: () => url,
            }
          }
        }
      }
      if (url === 'about:blank') {
        doc = parseHtml('<html><head></head><body></body></html>')
        frameDocs = []
        return { ok: () => true, status: () => 200, text: async () => '', url: () => url }
      }
      if (url.startsWith('data:')) {
        const comma = url.indexOf(',')
        const meta = url.slice(5, comma)
        const payload = url.slice(comma + 1)
        const html = meta.includes(';base64')
          ? decode(fromBase64(payload.replace(/\s+/g, '')))
          : decodeURIComponent(payload)
        doc = parseHtml(html)
        await runDocumentScripts()
        return { ok: () => true, status: () => 200, text: async () => html, url: () => url }
      }
      if (url.startsWith('file://') && options.fs) {
        const filePath = decodeURIComponent(url.slice('file://'.length))
        const html = decode(await options.fs.read(filePath))
        doc = parseHtml(html)
        await runDocumentScripts()
        return { ok: () => true, status: () => 200, text: async () => html, url: () => url }
      }
      const rawFetcher = options.fetch
      const fetcher: typeof fetch = (input, init) =>
        !rawFetcher || rawFetcher === globalThis.fetch
          ? globalThis.fetch(input, init)
          : rawFetcher(input, init)
      const resp = await fetcher(url)
      const html = await resp.text()
      doc = parseHtml(html)
      await runDocumentScripts()
      return {
        ok: () => resp.ok,
        status: () => resp.status,
        text: async () => html,
        url: () => url,
      }
    }

    const page = {
      $: async (sel: string) => {
        const items = queryAll(doc, sel)
        return items.length ? makeLocator(() => [items[0]!]) : null
      },
      $$: async (sel: string) => queryAll(doc, sel).map((el) => makeLocator(() => [el])),
      $$eval: async (sel: string, fn: (els: unknown[], arg?: unknown) => unknown, arg?: unknown) =>
        fn(queryAll(doc, sel).map(wrapElement), arg),
      $eval: async (sel: string, fn: (el: unknown, arg?: unknown) => unknown, arg?: unknown) => {
        const hit = queryAll(doc, sel)[0]
        if (!hit) throw new Error('failed to find element matching selector ' + sel)
        return fn(wrapElement(hit), arg)
      },
      addInitScript: async (script: string | { path: string }) => {
        if (typeof script === 'string') {
          initScripts.push(script)
          return
        }
        if (options.fs && script.path) initScripts.push(decode(await options.fs.read(script.path)))
      },
      addScriptTag: async (opts: { content?: string; path?: string }) => {
        const code =
          opts.content ?? (opts.path && options.fs ? decode(await options.fs.read(opts.path)) : '')
        if (code) await runScript(code)
      },
      addStyleTag: async (opts: { content?: string; path?: string }) => {
        const css =
          opts.content ?? (opts.path && options.fs ? decode(await options.fs.read(opts.path)) : '')
        if (css) {
          const styleEl = createNode('element', 'style')
          appendChild(styleEl, createNode('text', '#text', css))
          appendChild(walk(doc).find((el) => el.tag === 'head') ?? doc, styleEl)
        }
      },
      check: (sel: string) => makeLocator(() => queryAll(doc, sel)).check(),
      click: (sel: string) => makeLocator(() => queryAll(doc, sel)).click(),
      close: async () => {},
      content: async () => serializeHtml(doc),
      dblclick: (sel: string) => makeLocator(() => queryAll(doc, sel)).dblclick(),
      evaluate: async (fnOrExpr: unknown, arg?: unknown) => {
        if (typeof fnOrExpr === 'function') return await (fnOrExpr as (a: unknown) => unknown)(arg)
        const code = String(fnOrExpr).trim()
        if (code.includes('contentDocument') && code.includes('dispatchEvent')) {
          for (const d of [doc, ...frameDocs]) {
            for (const el of walk(d)) {
              for (const ev of interactEvents)
                if (el.attributes.has(ev)) await runScript(el.attributes.get(ev)!)
              await triggerEvent(el, 'click')
              if (el.tag === 'form') await triggerEvent(el, 'submit')
            }
          }
          return 0
        }
        const res = await Js.execute(
          code.startsWith('(') || code.startsWith('function') || code.includes('=>')
            ? '(' + code + ')(__arg__)'
            : code,
          { globals: { ...makeGlobals(), __arg__: arg } },
        )
        return res.value
      },
      evaluateHandle: async (fnOrExpr: unknown, arg?: unknown) => {
        const value = await page.evaluate(fnOrExpr, arg)
        return { dispose: async () => {}, jsonValue: async () => value }
      },
      exposeFunction: async (name: string, fn: (...args: unknown[]) => unknown) => {
        exposed.set(name, fn)
      },
      fill: (sel: string, value: string) => makeLocator(() => queryAll(doc, sel)).fill(value),
      focus: (sel: string) => makeLocator(() => queryAll(doc, sel)).focus(),
      frameLocator: (sel: string) => ({
        locator: (inner: string) =>
          makeLocator(() => {
            const iframes = queryAll(doc, sel)
            return iframes.flatMap((frame) => {
              const srcdoc = frame.attributes.get('srcdoc')
              return srcdoc ? queryAll(parseHtml(srcdoc), inner) : []
            })
          }),
      }),
      frames: () => [page],
      getAttribute: (sel: string, name: string) =>
        makeLocator(() => queryAll(doc, sel)).getAttribute(name),
      getByAltText: (text: RegExp | string) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            const alt = el.attributes.get('alt') ?? ''
            return typeof text === 'string' ? alt.includes(text) : text.test(alt)
          }),
        ),
      getByLabel: (text: RegExp | string) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            const aria = el.attributes.get('aria-label') ?? ''
            if (aria && (typeof text === 'string' ? aria.includes(text) : text.test(aria)))
              return true
            const id = el.attributes.get('id')
            if (!id) return false
            const label = walk(doc).find((l) => l.tag === 'label' && l.attributes.get('for') === id)
            const lt = label ? textOf(label) : ''
            return typeof text === 'string' ? lt.includes(text) : text.test(lt)
          }),
        ),
      getByPlaceholder: (text: RegExp | string) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            const ph = el.attributes.get('placeholder') ?? ''
            return typeof text === 'string' ? ph.includes(text) : text.test(ph)
          }),
        ),
      getByRole: (role: string, opts?: { name?: RegExp | string }) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            if (implicitRole(el) !== role) return false
            if (!opts?.name) return true
            const label = el.attributes.get('aria-label') ?? textOf(el).trim()
            return typeof opts.name === 'string' ? label.includes(opts.name) : opts.name.test(label)
          }),
        ),
      getByTestId: (id: string) =>
        makeLocator(() => walk(doc).filter((el) => el.attributes.get('data-testid') === id)),
      getByText: (text: RegExp | string) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            const t = textOf(el)
            return typeof text === 'string' ? t.includes(text) : text.test(t)
          }),
        ),
      getByTitle: (text: RegExp | string) =>
        makeLocator(() =>
          walk(doc).filter((el) => {
            const title = el.attributes.get('title') ?? ''
            return typeof text === 'string' ? title.includes(text) : text.test(title)
          }),
        ),
      goBack: async () => {
        if (historyIdx <= 0) return null
        historyIdx--
        return navigate(history[historyIdx]!, false)
      },
      goForward: async () => {
        if (historyIdx + 1 >= history.length) return null
        historyIdx++
        return navigate(history[historyIdx]!, false)
      },
      goto: (url: string) => navigate(url, true),
      hover: (sel: string) => makeLocator(() => queryAll(doc, sel)).hover(),
      innerHTML: (sel: string) => makeLocator(() => queryAll(doc, sel)).innerHTML(),
      innerText: (sel: string) => makeLocator(() => queryAll(doc, sel)).innerText(),
      inputValue: (sel: string) => makeLocator(() => queryAll(doc, sel)).inputValue(),
      isChecked: (sel: string) => makeLocator(() => queryAll(doc, sel)).isChecked(),
      isDisabled: (sel: string) => makeLocator(() => queryAll(doc, sel)).isDisabled(),
      isEnabled: (sel: string) => makeLocator(() => queryAll(doc, sel)).isEnabled(),
      isHidden: (sel: string) => makeLocator(() => queryAll(doc, sel)).isHidden(),
      isVisible: (sel: string) => makeLocator(() => queryAll(doc, sel)).isVisible(),
      locator: (sel: string) => makeLocator(() => queryAll(doc, sel)),
      mainFrame: () => page,
      off: (event: string, fn: (arg: unknown) => unknown) => {
        const list = listeners.get(event)
        if (!list) return
        const idx = list.indexOf(fn)
        if (idx >= 0) list.splice(idx, 1)
      },
      on: (event: string, fn: (arg: unknown) => unknown) => {
        const list = listeners.get(event) ?? []
        list.push(fn)
        listeners.set(event, list)
      },
      once: (event: string, fn: (arg: unknown) => unknown) => {
        const wrapped = (arg: unknown) => {
          page.off(event, wrapped)
          return fn(arg)
        }
        page.on(event, wrapped)
      },
      press: (sel: string, key: string) => makeLocator(() => queryAll(doc, sel)).press(key),
      querySelector: async (sel: string) => page.$(sel),
      querySelectorAll: async (sel: string) => page.$$(sel),
      reload: async () => navigate(currentUrl, false),
      route: async (
        pattern: RegExp | string,
        handler: (route: unknown) => Promise<void> | void,
      ) => {
        routes.push({ handler, pattern })
      },
      screenshot: async (opts: { path?: string } = {}) => {
        const png = await renderScreenshot(doc, viewport)
        if (opts.path && options.fs) {
          const dir = parentOf(opts.path)
          if (dir !== '/') await options.fs.mkdir(dir).catch(() => {})
          await options.fs.write(opts.path, png)
        }
        return png
      },
      selectOption: (sel: string, value: string) =>
        makeLocator(() => queryAll(doc, sel)).selectOption(value),
      setContent: async (html: string) => {
        doc = parseHtml(html)
        await runDocumentScripts()
      },
      setViewportSize: async (size: { height: number; width: number }) => {
        viewport = { height: size.height, width: size.width }
      },
      textContent: (sel: string) => makeLocator(() => queryAll(doc, sel)).textContent(),
      title: async () => {
        const t = walk(doc).find((el) => el.tag === 'title')
        return t ? textOf(t) : ''
      },
      type: (sel: string, value: string) => makeLocator(() => queryAll(doc, sel)).type(value),
      uncheck: (sel: string) => makeLocator(() => queryAll(doc, sel)).uncheck(),
      unroute: async (pattern: RegExp | string) => {
        for (let i = routes.length - 1; i >= 0; i--)
          if (routes[i]!.pattern === pattern) routes.splice(i, 1)
      },
      url: () => currentUrl,
      viewportSize: () => ({ ...viewport }),
      waitForEvent: async (event: string) =>
        new Promise((resolve) => {
          page.once(event, resolve)
        }),
      waitForFunction: async (fnOrExpr: unknown, arg?: unknown) => page.evaluate(fnOrExpr, arg),
      waitForLoadState: async () => {},
      waitForSelector: async (sel: string) => {
        const loc = makeLocator(() => queryAll(doc, sel))
        await loc.waitFor()
        return loc
      },
      waitForTimeout: async () => {},
      waitForURL: async () => {},
    }
    return page
  }

  const createContext = (
    opts: {
      baseURL?: string | undefined
      viewport?: { height: number; width: number } | undefined
    } = {},
  ) => {
    const pages: ReturnType<typeof createPage>[] = []
    const routes: {
      handler: (route: unknown) => Promise<void> | void
      pattern: RegExp | string
    }[] = []
    const initScripts: string[] = []
    const cookies: Record<string, unknown>[] = []
    return {
      addCookies: async (items: Record<string, unknown>[]) => {
        cookies.push(...items)
      },
      addInitScript: async (script: string | { path: string }) => {
        if (typeof script === 'string') initScripts.push(script)
        else if (options.fs && script.path)
          initScripts.push(decode(await options.fs.read(script.path)))
      },
      clearCookies: async () => {
        cookies.length = 0
      },
      close: async () => {
        pages.length = 0
      },
      cookies: async () => cookies.slice(),
      newPage: async () => {
        const page = createPage({
          baseURL: opts.baseURL,
          cookies,
          initScripts,
          routes,
          viewport: opts.viewport,
        })
        pages.push(page)
        return page
      },
      pages: () => pages.slice(),
      route: async (
        pattern: RegExp | string,
        handler: (route: unknown) => Promise<void> | void,
      ) => {
        routes.push({ handler, pattern })
      },
      unroute: async (pattern: RegExp | string) => {
        for (let i = routes.length - 1; i >= 0; i--)
          if (routes[i]!.pattern === pattern) routes.splice(i, 1)
      },
    }
  }

  const launch = async () => {
    const contexts: ReturnType<typeof createContext>[] = []
    return {
      close: async () => {
        contexts.length = 0
      },
      contexts: () => contexts.slice(),
      isConnected: () => true,
      newContext: async (opts?: {
        baseURL?: string | undefined
        viewport?: { height: number; width: number } | undefined
      }) => {
        const ctx = createContext(opts)
        contexts.push(ctx)
        return ctx
      },
      newPage: async (opts?: {
        baseURL?: string | undefined
        viewport?: { height: number; width: number } | undefined
      }) => createContext(opts).newPage(),
      version: () => '136.0.0.0',
    }
  }

  const requestApi = {
    newContext: async (
      opts: { baseURL?: string; extraHTTPHeaders?: Record<string, string> } = {},
    ) => {
      const rawFetcher = options.fetch
      const fetcher: typeof fetch = (input, init) =>
        !rawFetcher || rawFetcher === globalThis.fetch
          ? globalThis.fetch(input, init)
          : rawFetcher(input, init)
      const send = async (
        method: string,
        url: string,
        reqOpts: { data?: unknown; headers?: Record<string, string> } = {},
      ) => {
        const fullUrl = opts.baseURL ? new URL(url, opts.baseURL).href : url
        const body =
          reqOpts.data === undefined
            ? undefined
            : typeof reqOpts.data === 'string' || reqOpts.data instanceof Uint8Array
              ? reqOpts.data
              : JSON.stringify(reqOpts.data)
        const resp = await fetcher(fullUrl, {
          ...(body !== undefined ? { body: body as BodyInit } : {}),
          headers: { ...opts.extraHTTPHeaders, ...reqOpts.headers },
          method,
        })
        const bytes = new Uint8Array(await resp.arrayBuffer())
        return {
          body: async () => bytes,
          headers: () => Object.fromEntries(resp.headers.entries()),
          json: async () => JSON.parse(decode(bytes)),
          ok: () => resp.ok,
          status: () => resp.status,
          text: async () => decode(bytes),
          url: () => fullUrl,
        }
      }
      return {
        delete: (url: string, o?: { data?: unknown; headers?: Record<string, string> }) =>
          send('DELETE', url, o),
        dispose: async () => {},
        fetch: (
          url: string,
          o?: { data?: unknown; headers?: Record<string, string>; method?: string },
        ) => send(o?.method ?? 'GET', url, o),
        get: (url: string, o?: { headers?: Record<string, string> }) => send('GET', url, o),
        head: (url: string, o?: { headers?: Record<string, string> }) => send('HEAD', url, o),
        patch: (url: string, o?: { data?: unknown; headers?: Record<string, string> }) =>
          send('PATCH', url, o),
        post: (url: string, o?: { data?: unknown; headers?: Record<string, string> }) =>
          send('POST', url, o),
        put: (url: string, o?: { data?: unknown; headers?: Record<string, string> }) =>
          send('PUT', url, o),
      }
    },
  }

  const browserType = { launch }
  return {
    chromium: browserType,
    devices: {
      'Desktop Chrome': {
        userAgent: 'Mozilla/5.0 (X11; Linux x86_64) HeadlessChrome/136.0.0.0',
        viewport: { height: 720, width: 1280 },
      },
      'iPhone 14': {
        isMobile: true,
        userAgent: 'Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) Mobile/15E148',
        viewport: { height: 844, width: 390 },
      },
    },
    firefox: browserType,
    request: requestApi,
    webkit: browserType,
  }
}
