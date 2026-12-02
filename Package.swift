// swift-tools-version: 6.4

import PackageDescription

let package = Package(
    name: "AsyncOperators",
    platforms: [
        .iOS(.v26),
        .macOS(.v26),
        .tvOS(.v26),
        .watchOS(.v26),
        .visionOS(.v26),
    ],
    products: [
        .library(name: "AsyncOperators", targets: ["AsyncOperators"])
    ],
    targets: [
        .target(name: "AsyncOperators"),
        .testTarget(
            name: "AsyncOperatorsTests",
            dependencies: ["AsyncOperators"]
        ),
    ]
)
