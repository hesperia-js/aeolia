import stylistic from '@stylistic/eslint-plugin'
import { defineConfig } from 'oxlint'

export default defineConfig({
  jsPlugins: [{ name: '@stylistic', specifier: '@stylistic/eslint-plugin' }],
  rules: {
    ...stylistic.configs.recommended.rules,
    '@stylistic/lines-around-comment': [
      'error',
      {
        beforeBlockComment: true,
        allowBlockStart: true,
        allowObjectStart: true,
        allowArrayStart: true,
        allowInterfaceStart: true,
        allowTypeStart: true,
        allowEnumStart: true,
        allowModuleStart: true,
        ignorePattern: '^(?!\\*)',
      },
    ],
    '@stylistic/padding-line-between-statements': [
      'error',
      {
        blankLine: 'always',
        prev: ['const', 'let', 'var', 'using'],
        next: '*',
      },
      {
        blankLine: 'any',
        prev: ['const', 'let', 'var', 'using'],
        next: ['const', 'let', 'var', 'using'],
      },
      {
        blankLine: 'always',
        prev: '*',
        next: {
          selector:
            ':matches(IfStatement, ForStatement, ForInStatement, ForOfStatement, WhileStatement, DoWhileStatement, SwitchStatement, TryStatement)',
          lineMode: 'multiline',
        },
      },
      {
        blankLine: 'always',
        prev: {
          selector:
            ':matches(IfStatement, ForStatement, ForInStatement, ForOfStatement, WhileStatement, DoWhileStatement, SwitchStatement, TryStatement)',
          lineMode: 'multiline',
        },
        next: '*',
      },
    ],
  },
})
