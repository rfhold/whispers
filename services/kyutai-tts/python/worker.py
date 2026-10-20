"""One persistent model; synchronous pull steps keep both pipes bounded."""

import argparse
import base64
import contextlib
import os
import sys

from artifacts import verify
from protocol import read_frame, write_frame
from devices import CudaUnavailable, parse_device, select_device


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", required=True)
    parser.add_argument("--threads", required=True, type=int)
    parser.add_argument("--device", default="cpu", type=parse_device)
    args = parser.parse_args()
    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ["TRANSFORMERS_OFFLINE"] = "1"
    os.environ["NO_TORCH_COMPILE"] = "1"
    incoming, outgoing = sys.stdin.buffer, sys.stdout.buffer
    with open(os.devnull, "w") as sink, contextlib.redirect_stdout(sink), contextlib.redirect_stderr(sink):
        from inference import Inference

        try:
            if args.device != "cpu":
                import torch

                select_device(torch, args.device)
            model = Inference(verify(args.model_dir), args.threads, device=args.device)
        except CudaUnavailable:
            write_frame(outgoing, {"status": "cuda_unavailable"})
            return
        write_frame(outgoing, {"status": "ready"})
        while True:
            request = read_frame(incoming)
            if request["op"] == "start":
                model.start()
                write_frame(outgoing, {"status": "waiting"})
            elif request["op"] == "step":
                status, pcm = model.step(request["text"], request["end"], request["max_steps"])
                write_frame(outgoing, {"status": status, "audio": base64.b64encode(pcm).decode()})
            else:
                raise ValueError("unknown operation")


if __name__ == "__main__":
    try:
        main()
    except (Exception, KeyboardInterrupt):
        # Never leak prompt, paths, tensor data or upstream exception details.
        sys.exit(1)
