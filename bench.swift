import Foundation
import Metal

let device = MTLCreateSystemDefaultDevice()!
let queue = device.makeCommandQueue()!
let source = try ["hash.metal", "fill.metal"].map { try String(contentsOfFile: $0, encoding: .utf8) }.joined(separator: "\n")
let lib = try device.makeLibrary(source: source, options: nil)
let pipelines = try ["first", "populate", "last_hash"].map { try device.makeComputePipelineState(function: lib.makeFunction(name: $0)!) }
precondition(pipelines[1].threadExecutionWidth == 32)
let mem = device.makeBuffer(length: 1024*1024*1024, options: .storageModePrivate)!
let result = device.makeBuffer(length: 32*1024, options: .storageModeShared)!
let input = FileHandle.standardInput
let output = FileHandle.standardOutput
FileHandle.standardError.write(Data("Metal: \(device.name), SIMD \(pipelines[1].threadExecutionWidth)\n".utf8))
while true {
    let request = input.readData(ofLength: 8)
    if request.isEmpty { break }
    precondition(request.count == 8)
    var base = request.withUnsafeBytes { $0.loadUnaligned(as: UInt32.self) }
    let size = Int(request.withUnsafeBytes { $0.loadUnaligned(fromByteOffset: 4, as: UInt32.self) })
    precondition(size > 0 && size <= 1024 && size % 32 == 0)
    autoreleasepool {
        let command = queue.makeCommandBuffer()!
        for (i, pipeline) in pipelines.enumerated() {
            let encoder = command.makeComputeCommandEncoder()!
            encoder.setComputePipelineState(pipeline)
            encoder.setBuffer(mem, offset: 0, index: 0)
            if i == 0 { encoder.setBytes(&base, length: 4, index: 1) }
            if i == 2 { encoder.setBuffer(result, offset: 0, index: 1) }
            let groups = [size/16, size, size/32][i]
            encoder.dispatchThreadgroups(MTLSize(width: groups, height: 1, depth: 1), threadsPerThreadgroup: MTLSize(width: 32, height: 1, depth: 1))
            encoder.endEncoding()
        }
        command.commit()
        command.waitUntilCompleted()
        guard command.status == .completed else { fatalError(String(describing: command.error)) }
        output.write(Data(bytesNoCopy: result.contents(), count: size*32, deallocator: .none))
    }
}
