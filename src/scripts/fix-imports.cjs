const fs = require('fs')
const path = require('path')

// Recursively collect all .js files under a directory
function findJsFiles(dir, files = []) {
  const items = fs.readdirSync(dir)
  for (const item of items) {
    const fullPath = path.join(dir, item)
    const stat = fs.statSync(fullPath)
    if (stat.isDirectory()) {
      findJsFiles(fullPath, files)
    } else if (item.endsWith('.js')) {
      files.push(fullPath)
    }
  }
  return files
}

// Check if path is a directory
function isDirectory(basePath, importPath) {
  try {
    const fullPath = path.resolve(basePath, importPath)
    return fs.statSync(fullPath).isDirectory()
  } catch {
    return false
  }
}

// Find the installed package dir for a bare specifier, walking up node_modules
function findPackageDir(fileDir, importPath) {
  const parts = importPath.split('/')
  const name = importPath.startsWith('@') ? parts.slice(0, 2).join('/') : parts[0]
  for (let dir = fileDir; ; dir = path.dirname(dir)) {
    const candidate = path.join(dir, 'node_modules', name)
    if (fs.existsSync(path.join(candidate, 'package.json'))) {
      return { dir: candidate, name }
    }
    if (path.dirname(dir) === dir) return null
  }
}

// Package subpaths without an exports map need an explicit .js or /index.js
function needsJsExtension(importPath, fileDir) {
  if (importPath.startsWith('node:') || importPath.startsWith('src/')) return false

  const pkg = findPackageDir(fileDir, importPath)
  if (!pkg || importPath === pkg.name) return false

  try {
    const manifest = JSON.parse(fs.readFileSync(path.join(pkg.dir, 'package.json'), 'utf8'))
    if (manifest.exports) return false
  } catch {
    return false
  }

  const subPath = importPath.slice(pkg.name.length + 1)
  const target = path.join(pkg.dir, subPath)
  if (fs.existsSync(`${target}.js`)) return 'file'
  if (isDirectory(pkg.dir, subPath) && fs.existsSync(path.join(target, 'index.js'))) return 'index'
  return false
}

function normalizeJsExtension(importPath) {
  return importPath.replace(/(?:\.js)+$/u, '.js')
}

function withJsExtension(importPath) {
  return normalizeJsExtension(`${importPath}.js`)
}

function normalizeVeranaTypesImport(match, importPath) {
  if (!importPath.startsWith('@verana-labs/verana-types/')) {
    return null
  }

  const normalizedImportPath = importPath.replace(/(?:\.js)+$/u, '')
  if (normalizedImportPath !== importPath) {
    return {
      match: match.replace(importPath, normalizedImportPath),
      modified: true,
    }
  }

  return { match, modified: false }
}

function normalizeAlreadyJsImport(match, importPath) {
  if (importPath.endsWith('.json')) {
    return { match, modified: false }
  }

  if (importPath.endsWith('.js')) {
    const normalizedImportPath = normalizeJsExtension(importPath)
    if (normalizedImportPath !== importPath) {
      return {
        match: match.replace(importPath, normalizedImportPath),
        modified: true,
      }
    }
    return { match, modified: false }
  }

  return null
}

// Fix imports/exports in a single file
function fixImportsInFile(filePath) {
  try {
    let content = fs.readFileSync(filePath, 'utf8')
    let modified = false
    const fileDir = path.dirname(filePath)

    // Match both import and export statements
    const importExportRegex = /\b(import|export)\s+(?:[\s\S]+?\s+from\s+)?['"]([^'"]+)['"]/g

    const dynamicImportRegex = /import\s*\(\s*['"]([^'"]+)['"]\s*\)/g

    content = content.replace(importExportRegex, (match, keyword, importPath) => {
      const normalizedVeranaTypesImport = normalizeVeranaTypesImport(match, importPath)
      if (normalizedVeranaTypesImport) {
        modified = modified || normalizedVeranaTypesImport.modified
        return normalizedVeranaTypesImport.match
      }

      const normalizedAlreadyJsImport = normalizeAlreadyJsImport(match, importPath)
      if (normalizedAlreadyJsImport) {
        modified = modified || normalizedAlreadyJsImport.modified
        return normalizedAlreadyJsImport.match
      }

      // Handle known packages
      const jsExtType = needsJsExtension(importPath, fileDir)
      if (jsExtType) {
        modified = true
        if (jsExtType === 'index') {
          return match.replace(importPath, normalizeJsExtension(`${importPath}/index.js`))
        }
        return match.replace(importPath, withJsExtension(importPath))
      }

      // Handle relative imports (./ or ../)
      if (importPath.startsWith('./') || importPath.startsWith('../')) {
        modified = true
        if (isDirectory(fileDir, importPath)) {
          return match.replace(importPath, normalizeJsExtension(`${importPath}/index.js`))
        } else {
          return match.replace(importPath, withJsExtension(importPath))
        }
      }
      return match // leave other imports untouched
    })

    // Fix dynamic imports
    content = content.replace(dynamicImportRegex, (match, importPath) => {
      const normalizedVeranaTypesImport = normalizeVeranaTypesImport(match, importPath)
      if (normalizedVeranaTypesImport) {
        modified = modified || normalizedVeranaTypesImport.modified
        return normalizedVeranaTypesImport.match
      }

      const normalizedAlreadyJsImport = normalizeAlreadyJsImport(match, importPath)
      if (normalizedAlreadyJsImport) {
        modified = modified || normalizedAlreadyJsImport.modified
        return normalizedAlreadyJsImport.match
      }

      // Handle known packages
      const jsExtType = needsJsExtension(importPath, fileDir)
      if (jsExtType) {
        modified = true
        if (jsExtType === 'index') {
          return match.replace(importPath, normalizeJsExtension(`${importPath}/index.js`))
        }
        return match.replace(importPath, withJsExtension(importPath))
      }

      // Handle relative imports (./ or ../)
      if (importPath.startsWith('./') || importPath.startsWith('../')) {
        modified = true
        if (isDirectory(fileDir, importPath)) {
          return match.replace(importPath, normalizeJsExtension(`${importPath}/index.js`))
        } else {
          return match.replace(importPath, withJsExtension(importPath))
        }
      }
      return match // leave other imports untouched
    })

    if (modified) {
      fs.writeFileSync(filePath, content, 'utf8')
      console.log(`Fixed imports in: ${filePath}`)
    }
  } catch (err) {
    console.error(`Error processing ${filePath}:`, err.message)
  }
}

// --- Main execution ---
console.log('🔧 Fixing missing .js or /index.js extensions in compiled files...')
const distDir = path.resolve(__dirname, '..', '..', 'dist')

if (!fs.existsSync(distDir)) {
  console.error('❌ dist directory not found! Please run your build first.')
  process.exit(1)
}

const jsFiles = findJsFiles(distDir)
console.log(`📁 Found ${jsFiles.length} JavaScript files to process`)

jsFiles.forEach(fixImportsInFile)

console.log('✅ All files processed. Try running pnpm start again.')
