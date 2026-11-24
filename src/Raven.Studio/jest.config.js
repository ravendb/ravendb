module.exports = {
    'roots': [
        '<rootDir>'
    ],
    'testEnvironment': 'jsdom',
    'moduleFileExtensions': [
        'ts',
        'tsx',
        'js',
        'jsx',
        'json',
    ],
    "testRegex": [ "(/__tests__/.*|(\\.|/)(spec))\\.[jt]sx?$" ],
    'transform': {
        '.*\.tsx?$': '@swc/jest',
        "node_modules.+\\.m?js$": "@swc/jest",
        "^.+\\.html?$": "<rootDir>/typescript/test/htmlLoader.js"
    },
    "transformIgnorePatterns": [
        "/node_modules/(?!(storybook|@storybook|d3-[a-z-]+|internmap)/)",
    ],
    "setupFiles": [
        "./scripts/setup_jest.js",
    ],
    "setupFilesAfterEnv": [
        "./scripts/setup_console_guard.ts",
        "./scripts/setup_runtime.ts",
        "jest-extended/all",
    ],
    moduleDirectories: [
        "node_modules",
        "<rootDir>/typescript"
    ],
    moduleNameMapper: {
        "\\.(css|less|scss)$": "<rootDir>/typescript/test/__mocks__/styleMock.js",
        "\\.(jpg|jpeg|png|gif|eot|otf|webp|svg|ttf|woff|woff2|mp4|webm|wav|mp3|m4a|aac|oga|docx|pdf)$": "<rootDir>/typescript/test/__mocks__/fileMock.js",
        "^common/(.*)$": "<rootDir>/typescript/common/$1",
        "^components/(.*)$": "<rootDir>/typescript/components/$1",
        "^views/(.*)$": "<rootDir>/wwwroot/App/views/$1",
        "^test/(.*)$": "<rootDir>/typescript/test/$1",
        "^external/(.*)$": "<rootDir>/typescript/external/$1",
        "^models/(.*)$": "<rootDir>/typescript/models/$1",
        "^plugins/(.*)$": "<rootDir>/node_modules/durandal/js/plugins/$1",
        "^durandal/(.*)$": "<rootDir>/node_modules/durandal/js/$1",
        "^endpoints$":  "<rootDir>/typings/server/endpoints",
        "^configuration$":  "<rootDir>/typings/server/configuration",
        "^d3$": "<rootDir>/wwwroot/Content/custom_d3",
        "^qrcodejs$": "<rootDir>/wwwroot/Content/custom_qrcode",
        "^hooks/(.*)$": "<rootDir>/typescript/components/hooks/$1",
    },
    "reporters": [
        "default",
        "jest-junit"
    ]
}
