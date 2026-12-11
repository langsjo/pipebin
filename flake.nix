{
  description = "pipebin: in-memory HTTP pipe relay";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          lib = pkgs.lib;
          pipebin = pkgs.buildGoModule {
            pname = "pipebin";
            version = "0.1.0";
            src = lib.cleanSourceWith {
              src = lib.cleanSource ./.;
              filter =
                path: _type:
                let
                  base = baseNameOf path;
                in
                base != "result" && !(lib.hasPrefix "result-" base);
            };
            vendorHash = null;
            env.CGO_ENABLED = 0;
            ldflags = [
              "-s"
              "-w"
            ];
            # Sandboxed nix builds cannot run the nginx/curl integration suite.
            excludedPackages = [ "integration" ];
            meta = {
              description = "In-memory HTTP pipe relay";
              mainProgram = "pipebin";
            };
          };
        in
        {
          default = pipebin;
          inherit pipebin;
        }
      );

      devShells = forAllSystems (
        pkgs:
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              go
              gopls
              curl
              nginx
              openssl
            ];
          };
        }
      );
    };
}
