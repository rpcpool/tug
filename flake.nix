{
  description = "Tug, a GitOps controller for Nomad";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = {nixpkgs, ...}: let
    inherit (nixpkgs) lib;
    forEachSystem = lib.genAttrs [
      "aarch64-linux"
      "x86_64-linux"
    ];
  in {
    devShells = forEachSystem (system: let
      pkgs = nixpkgs.legacyPackages.${system};
    in {
      default = pkgs.mkShell {
        packages = with pkgs; [
          git
          go_1_27
          goreleaser
          opentofu
          openssh
          syft
        ];
      };
    });

    packages = forEachSystem (system: let
      pkgs = nixpkgs.legacyPackages.${system};
    in {
      default = pkgs.buildGo127Module {
        pname = "tug";
        version = "unstable";
        src = lib.fileset.toSource {
          root = ./.;
          fileset = lib.fileset.unions [
            ./cmd
            ./examples
            ./go.mod
            ./go.sum
            ./internal
            ./LICENSE
          ];
        };
        vendorHash = "sha256-9NywiCJy+SOisHx1aiTxiryAjWwejzyika9UaGKRpfA=";
        subPackages = ["cmd/tug"];
        nativeBuildInputs = with pkgs; [git makeWrapper];

        postFixup = ''
          wrapProgram "$out/bin/tug" --prefix PATH : ${lib.makeBinPath [pkgs.git pkgs.openssh]}
        '';

        meta = {
          description = "GitOps controller for Nomad";
          mainProgram = "tug";
          license = lib.licenses.agpl3Only;
        };
      };
    });
  };
}
