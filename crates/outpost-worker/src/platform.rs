use outpost_protocol::Traits;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command as StdCommand;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct DetectedGpu {
    pub vendor: String,
    pub family: String,
    pub uarch: String,
    pub model: String,
    pub name: String,
    pub cu_count: Option<u32>,
    pub vram_gb: Option<u64>,
    pub unified_mem: Option<bool>,
    pub has_display: Option<bool>,
    pub pci_bus_id: Option<String>,
    pub render_minor: Option<u32>,
    pub extra_tags: Vec<String>,
}

/// Auto-detect host OS, CPU, and GPU hardware traits aligned with `spasm`'s
/// `vendor / family / uarch / model` taxonomy.
pub fn detect_traits() -> Traits {
    let mut traits = Traits::default();
    traits
        .attributes
        .insert("os".into(), std::env::consts::OS.to_string());
    traits
        .attributes
        .insert("arch".into(), std::env::consts::ARCH.to_string());

    if let Ok(host) = hostname::get() {
        if let Ok(s) = host.into_string() {
            traits.attributes.insert("hostname".into(), s);
        }
    }

    let logical_threads = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    traits
        .attributes
        .insert("cpu.threads".into(), logical_threads.to_string());

    #[cfg(target_os = "linux")]
    detect_linux_traits(&mut traits, logical_threads);

    #[cfg(not(target_os = "linux"))]
    {
        traits
            .attributes
            .insert("cpu.cores".into(), logical_threads.to_string());
        traits
            .attributes
            .insert("cpu_cores".into(), logical_threads.to_string());
        detect_cpu_isa_traits(&mut traits);
    }

    traits
}

#[cfg(target_os = "linux")]
fn detect_linux_traits(traits: &mut Traits, logical_threads: u32) {
    // Kernel release
    if let Ok(release) = fs::read_to_string("/proc/sys/kernel/osrelease") {
        traits
            .attributes
            .insert("kernel".into(), release.trim().to_string());
    }

    // RAM in GiB
    if let Ok(meminfo) = fs::read_to_string("/proc/meminfo") {
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                if let Some(kb_str) = rest.split_whitespace().next() {
                    if let Ok(kb) = kb_str.parse::<u64>() {
                        let gb = (kb as f64 / (1024.0 * 1024.0)).round() as u64;
                        traits.attributes.insert("ram_gb".into(), gb.max(1).to_string());
                    }
                }
                break;
            }
        }
    }

    // Physical CPU cores (matches spasm-runtime/src/cpu.rs)
    let phys_cores = read_cpu_physical_cores().unwrap_or(logical_threads);
    traits
        .attributes
        .insert("cpu.cores".into(), phys_cores.to_string());
    traits
        .attributes
        .insert("cpu_cores".into(), phys_cores.to_string());

    // CPU silicon vendor, marketing name, and ISA family/uarch/model
    detect_linux_cpu_info(traits);
    detect_cpu_isa_traits(traits);

    // Device-tree board model (ARM SBCs: Raspberry Pi, Orange Pi, Jetson, etc.)
    if let Ok(dt_model) = fs::read_to_string("/proc/device-tree/model") {
        let cleaned = dt_model.trim_matches(|c: char| c == '\0' || c.is_whitespace());
        if !cleaned.is_empty() {
            traits
                .attributes
                .insert("board.model".into(), cleaned.to_string());
            traits.tags.insert("sbc".into());
        }
    }

    // Discover all GPUs (KFD AMD -> NVIDIA -> Intel/other DRM)
    let mut gpus = Vec::new();
    let mut seen_pci: Vec<String> = Vec::new();

    for g in discover_kfd_amd_gpus() {
        if let Some(ref bus) = g.pci_bus_id {
            seen_pci.push(bus.clone());
        }
        gpus.push(g);
    }

    for g in discover_nvidia_gpus() {
        if let Some(ref bus) = g.pci_bus_id {
            if seen_pci.contains(bus) {
                continue;
            }
            seen_pci.push(bus.clone());
        }
        gpus.push(g);
    }

    for g in discover_drm_fallback_gpus(&seen_pci) {
        if let Some(ref bus) = g.pci_bus_id {
            seen_pci.push(bus.clone());
        }
        gpus.push(g);
    }

    if !gpus.is_empty() {
        traits.attributes.insert("gpu.count".into(), gpus.len().to_string());
        traits.tags.insert("gpu".into());

        // Populate indexed attributes for every GPU + union tags so multi-GPU matching works seamlessly
        for (idx, g) in gpus.iter().enumerate() {
            let prefix = format!("gpu.{idx}");
            traits
                .attributes
                .insert(format!("{prefix}.vendor"), g.vendor.clone());
            traits
                .attributes
                .insert(format!("{prefix}.family"), g.family.clone());
            traits
                .attributes
                .insert(format!("{prefix}.uarch"), g.uarch.clone());
            traits
                .attributes
                .insert(format!("{prefix}.model"), g.model.clone());
            traits
                .attributes
                .insert(format!("{prefix}.name"), g.name.clone());
            if let Some(cu) = g.cu_count {
                traits
                    .attributes
                    .insert(format!("{prefix}.cu"), cu.to_string());
            }
            if let Some(vram) = g.vram_gb {
                traits
                    .attributes
                    .insert(format!("{prefix}.vram_gb"), vram.to_string());
            }
            if let Some(uma) = g.unified_mem {
                traits
                    .attributes
                    .insert(format!("{prefix}.unified_mem"), uma.to_string());
            }
            if let Some(disp) = g.has_display {
                traits
                    .attributes
                    .insert(format!("{prefix}.has_display"), disp.to_string());
            }
            if let Some(ref bus) = g.pci_bus_id {
                traits
                    .attributes
                    .insert(format!("{prefix}.pci_bus_id"), bus.clone());
            }
            if let Some(minor) = g.render_minor {
                traits
                    .attributes
                    .insert(format!("{prefix}.drm_render"), format!("renderD{minor}"));
            }

            // Add searchable tags for every connected GPU
            traits.tags.insert(g.vendor.clone());
            traits.tags.insert(g.family.clone());
            traits.tags.insert(g.uarch.clone());
            traits.tags.insert(g.model.clone());
            for t in &g.extra_tags {
                traits.tags.insert(t.clone());
            }
        }

        // Primary GPU convenience attributes (prefer first discrete GPU, else gpu.0)
        let primary = gpus
            .iter()
            .find(|g| g.unified_mem == Some(false))
            .unwrap_or(&gpus[0]);
        traits
            .attributes
            .insert("gpu.vendor".into(), primary.vendor.clone());
        traits
            .attributes
            .insert("gpu.family".into(), primary.family.clone());
        traits
            .attributes
            .insert("gpu.uarch".into(), primary.uarch.clone());
        traits
            .attributes
            .insert("gpu.model".into(), primary.model.clone());
        traits
            .attributes
            .insert("gpu.name".into(), primary.name.clone());
        if let Some(cu) = primary.cu_count {
            traits.attributes.insert("gpu.cu".into(), cu.to_string());
        }
        if let Some(vram) = primary.vram_gb {
            traits
                .attributes
                .insert("gpu.vram_gb".into(), vram.to_string());
        }
        if let Some(uma) = primary.unified_mem {
            traits
                .attributes
                .insert("gpu.unified_mem".into(), uma.to_string());
        }
    }

    if Path::new("/dev/kfd").exists() {
        traits.attributes.insert("kfd".into(), "true".into());
        traits.tags.insert("kfd".into());
    }
    if Path::new("/var/run/docker.sock").exists() {
        traits.attributes.insert("docker".into(), "true".into());
    }
}

/// Detect CPU ISA `family / uarch / model` aligned with `spasm-isa::Arch`.
fn detect_cpu_isa_traits(traits: &mut Traits) {
    traits.tags.insert("cpu".into());

    #[cfg(target_arch = "x86_64")]
    {
        let (uarch, model) = if std::arch::is_x86_feature_detected!("avx512f")
            && std::arch::is_x86_feature_detected!("avx512vl")
            && std::arch::is_x86_feature_detected!("avx512dq")
            && std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512vnni")
        {
            ("avx512", "x86_64_avx512")
        } else if std::arch::is_x86_feature_detected!("avx2")
            && std::arch::is_x86_feature_detected!("fma")
        {
            ("avx2", "x86_64_avx2")
        } else {
            ("x86_64", "x86_64")
        };

        traits.attributes.insert("cpu.family".into(), "x86_64".into());
        traits.attributes.insert("cpu.uarch".into(), uarch.into());
        traits.attributes.insert("cpu.model".into(), model.into());
        traits.tags.insert("x86_64".into());
        traits.tags.insert(uarch.into());
        traits.tags.insert(model.into());
    }

    #[cfg(target_arch = "aarch64")]
    {
        let features = read_linux_cpu_features();
        let (uarch, model) = if features.iter().any(|f| f == "sve2") {
            ("sve2", "aarch64_sve2")
        } else if features.iter().any(|f| f == "sve") {
            ("sve", "aarch64_sve")
        } else if features.iter().any(|f| f == "asimd") {
            ("neon", "aarch64_neon")
        } else {
            ("aarch64", "aarch64")
        };
        traits
            .attributes
            .insert("cpu.family".into(), "aarch64".into());
        traits.attributes.insert("cpu.uarch".into(), uarch.into());
        traits.attributes.insert("cpu.model".into(), model.into());
        traits.tags.insert("aarch64".into());
        traits.tags.insert(uarch.into());
        traits.tags.insert(model.into());
    }

    #[cfg(target_arch = "arm")]
    {
        let features = read_linux_cpu_features();
        let (uarch, model) = if features.iter().any(|f| f == "neon") {
            ("neon", "arm_neon")
        } else {
            ("arm", "arm")
        };
        traits.attributes.insert("cpu.family".into(), "arm".into());
        traits.attributes.insert("cpu.uarch".into(), uarch.into());
        traits.attributes.insert("cpu.model".into(), model.into());
        traits.tags.insert("arm".into());
        traits.tags.insert(uarch.into());
        traits.tags.insert(model.into());
    }

    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "arm")))]
    {
        let a = std::env::consts::ARCH;
        traits.attributes.insert("cpu.family".into(), a.into());
        traits.attributes.insert("cpu.uarch".into(), a.into());
        traits.attributes.insert("cpu.model".into(), a.into());
        traits.tags.insert(a.into());
    }
}

#[cfg(target_os = "linux")]
#[allow(dead_code)]
fn read_linux_cpu_features() -> Vec<String> {
    let Ok(text) = fs::read_to_string("/proc/cpuinfo") else {
        return Vec::new();
    };
    for line in text.lines() {
        if let Some(rest) = line
            .strip_prefix("Features")
            .or_else(|| line.strip_prefix("flags"))
        {
            if let Some((_, val)) = rest.split_once(':') {
                return val.split_whitespace().map(|s| s.to_string()).collect();
            }
        }
    }
    Vec::new()
}

#[cfg(target_os = "linux")]
fn detect_linux_cpu_info(traits: &mut Traits) {
    let Ok(text) = fs::read_to_string("/proc/cpuinfo") else {
        return;
    };
    let mut vendor_raw = None;
    let mut model_name = None;
    let mut arm_impl = None;

    for line in text.lines() {
        if vendor_raw.is_none() {
            if let Some(rest) = line.strip_prefix("vendor_id") {
                if let Some((_, v)) = rest.split_once(':') {
                    vendor_raw = Some(v.trim().to_string());
                }
            }
        }
        if model_name.is_none() {
            if let Some(rest) = line
                .strip_prefix("model name")
                .or_else(|| line.strip_prefix("Model"))
            {
                if let Some((_, v)) = rest.split_once(':') {
                    let t = v.trim();
                    if !t.is_empty() {
                        model_name = Some(t.to_string());
                    }
                }
            }
        }
        if arm_impl.is_none() {
            if let Some(rest) = line.strip_prefix("CPU implementer") {
                if let Some((_, v)) = rest.split_once(':') {
                    arm_impl = Some(v.trim().to_ascii_lowercase());
                }
            }
        }
        if vendor_raw.is_some() && model_name.is_some() {
            break;
        }
    }

    let vendor = match vendor_raw.as_deref() {
        Some("AuthenticAMD") => Some("amd"),
        Some("GenuineIntel") => Some("intel"),
        Some(other) if !other.is_empty() => Some(other),
        _ => match arm_impl.as_deref() {
            Some("0x41") => Some("arm"),
            Some("0x42") => Some("broadcom"),
            Some("0x4e") => Some("nvidia"),
            Some("0x51") => Some("qualcomm"),
            Some("0x61") => Some("apple"),
            Some("0xc0") => Some("ampere"),
            _ => None,
        },
    };
    if let Some(v) = vendor {
        traits.attributes.insert("cpu.vendor".into(), v.to_string());
    }
    if let Some(name) = model_name {
        traits.attributes.insert("cpu.name".into(), name);
    }
}

#[cfg(target_os = "linux")]
fn read_cpu_physical_cores() -> Option<u32> {
    let entries = fs::read_dir("/sys/devices/system/cpu").ok()?;
    let mut cores: Vec<(u32, u32)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        let Some(rest) = s.strip_prefix("cpu") else { continue };
        if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let topo = entry.path().join("topology");
        let Ok(pkg_s) = fs::read_to_string(topo.join("physical_package_id")) else {
            continue;
        };
        let Ok(core_s) = fs::read_to_string(topo.join("core_id")) else {
            continue;
        };
        let (Ok(pkg), Ok(core)) = (pkg_s.trim().parse::<u32>(), core_s.trim().parse::<u32>()) else {
            continue;
        };
        let pair = (pkg, core);
        if !cores.contains(&pair) {
            cores.push(pair);
        }
    }
    if cores.is_empty() {
        None
    } else {
        Some(cores.len() as u32)
    }
}

/// Classify an AMD KFD `gfx_target_version` (`major*10000 + minor*100 + stepping`)
/// into `(vendor, family, uarch, model)` matching `spasm-isa::Arch`.
pub fn classify_amd_gfx_version(v: u32) -> (&'static str, String, String, String) {
    let major = v / 10000;
    let minor = (v / 100) % 100;
    let step = v % 100;
    let model = format!("gfx{major}{minor}{step:x}");

    let (family, uarch) = match (major, minor, step) {
        (12, 0, _) => ("rdna".to_string(), "rdna4".to_string()),
        (11, 5, _) => ("rdna".to_string(), "rdna35".to_string()),
        (11, 0, _) => ("rdna".to_string(), "rdna3".to_string()),
        (10, 3, _) => ("rdna".to_string(), "rdna2".to_string()),
        (10, 1, _) => ("rdna".to_string(), "rdna1".to_string()),
        (9, 5, _) => ("cdna".to_string(), "cdna4".to_string()),
        (9, 4, _) => ("cdna".to_string(), "cdna3".to_string()),
        (9, 0, 10) => ("cdna".to_string(), "cdna2".to_string()),
        (9, 0, 8) => ("cdna".to_string(), "cdna1".to_string()),
        (9, 0, _) => ("gcn".to_string(), "vega".to_string()),
        _ => ("amdgpu".to_string(), format!("gfx{major}{minor}")),
    };

    ("amd", family, uarch, model)
}

/// Classify an NVIDIA compute capability string (e.g. `"8.9"`, `"9.0"`, `"12.0"`)
/// into `(vendor, family, uarch, model)`.
pub fn classify_nvidia_compute_cap(cap: &str) -> (&'static str, String, String, String) {
    let cleaned = cap.trim();
    if let Some((maj_s, min_s)) = cleaned.split_once('.') {
        if let (Ok(maj), Ok(min)) = (maj_s.parse::<u32>(), min_s.parse::<u32>()) {
            let family = match (maj, min) {
                (10 | 12, _) => "blackwell",
                (9, _) => "hopper",
                (8, 9) => "ada",
                (8, _) => "ampere",
                (7, 5) => "turing",
                (7, _) => "volta",
                (6, _) => "pascal",
                _ => "cuda",
            };
            let uarch = format!("sm{maj}{min}");
            let model = format!("sm_{maj}{min}");
            return ("nvidia", family.to_string(), uarch, model);
        }
    }
    ("nvidia", "cuda".to_string(), "cuda".to_string(), cleaned.to_string())
}

/// Classify an Intel DRM PCI device ID into `(vendor, family, uarch, model)`.
pub fn classify_intel_pci_device(device_hex: &str) -> (&'static str, String, String, String) {
    let clean = device_hex.trim().to_ascii_lowercase();
    let hex_part = clean.strip_prefix("0x").unwrap_or(&clean);
    let dev_id = u16::from_str_radix(hex_part, 16).unwrap_or(0);
    let uarch = match dev_id & 0xFF00 {
        0xE200 => "xe2_hpg",
        0x6400 => "xe2_lpg",
        0x5600 => "xe_hpg",
        0x7D00 => "xe_lpg",
        0x0B00 => "xe_hpc",
        _ => "xe",
    };
    (
        "intel",
        "xe".to_string(),
        uarch.to_string(),
        format!("0x{dev_id:04x}"),
    )
}

#[cfg(target_os = "linux")]
fn parse_kfd_kv(path: &Path) -> Vec<(String, u64)> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let k = parts.next()?.to_string();
            let v = parts.next()?.parse::<u64>().ok()?;
            Some((k, v))
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn get_kfd_prop(props: &[(String, u64)], key: &str) -> u64 {
    props
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| *v)
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
fn read_u64_sysfs(path: &Path) -> u64 {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
fn render_node_has_connected_display(render_minor: u32) -> bool {
    let drm_dir = format!("/sys/class/drm/renderD{render_minor}/device/drm");
    let Ok(entries) = fs::read_dir(&drm_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if !name_str.starts_with("card") {
            continue;
        }
        let card_path = Path::new("/sys/class/drm").join(&name);
        let Ok(conns) = fs::read_dir(&card_path) else {
            continue;
        };
        let prefix = format!("{name_str}-");
        for conn in conns.flatten() {
            let cname = conn.file_name();
            if !cname.to_string_lossy().starts_with(&prefix) {
                continue;
            }
            if let Ok(status) = fs::read_to_string(conn.path().join("status")) {
                if status.trim() == "connected" {
                    return true;
                }
            }
        }
    }
    false
}

/// Classify whether an AMD KFD GPU node is an APU (unified memory) vs discrete GPU.
/// Note: Linux KFD prints `local_mem_size 0` for both APUs and dGPUs on modern kernels,
/// so we check DRM `mem_info_vram_vendor` and compare KFD VRAM bank size vs DRM `mem_info_vram_total`.
pub fn classify_amd_is_apu(
    has_vram_vendor: bool,
    kfd_vram_bytes: u64,
    drm_vram_total: u64,
) -> bool {
    if has_vram_vendor {
        return false;
    }
    if kfd_vram_bytes == 0 {
        return true;
    }
    if drm_vram_total > 0 {
        // On APUs, KFD's heap_type=1 bank reflects unified TTM/system memory (much larger
        // than the small BIOS VRAM carveout reported in DRM `mem_info_vram_total`).
        // On dGPUs, both report the exact physical VRAM size.
        return kfd_vram_bytes > drm_vram_total;
    }
    false
}

/// Discover AMD GPUs from Linux KFD topology (same sysfs mechanism as `spasm-runtime/src/topology.rs`).
#[cfg(target_os = "linux")]
fn discover_kfd_amd_gpus() -> Vec<DetectedGpu> {
    let base = Path::new("/sys/class/kfd/kfd/topology/nodes");
    let Ok(entries) = fs::read_dir(base) else {
        return Vec::new();
    };
    let mut gpus: Vec<(u32, DetectedGpu)> = Vec::new();

    for entry in entries.flatten() {
        let node_path = entry.path();
        let Ok(gpu_id_str) = fs::read_to_string(node_path.join("gpu_id")) else {
            continue;
        };
        let Ok(gpu_id) = gpu_id_str.trim().parse::<u32>() else {
            continue;
        };
        if gpu_id == 0 {
            continue;
        }

        let props = parse_kfd_kv(&node_path.join("properties"));
        let simd_count = get_kfd_prop(&props, "simd_count") as u32;
        if simd_count == 0 {
            continue;
        }
        let simd_per_cu = get_kfd_prop(&props, "simd_per_cu").max(1) as u32;
        let cu_count = simd_count / simd_per_cu;
        let drm_render_minor = get_kfd_prop(&props, "drm_render_minor") as u32;
        let gfx_target_version = get_kfd_prop(&props, "gfx_target_version") as u32;

        let pci_domain = get_kfd_prop(&props, "domain") as u32;
        let pci_loc = get_kfd_prop(&props, "location_id") as u32;
        let pci_bus_id = format!(
            "{:04x}:{:02x}:{:02x}.{:x}",
            pci_domain,
            (pci_loc >> 8) & 0xFF,
            (pci_loc >> 3) & 0x1F,
            pci_loc & 0x07
        );

        let (vendor, family, uarch, model) = classify_amd_gfx_version(gfx_target_version);

        // Read KFD VRAM bank(s) and DRM sysfs memory info to distinguish APU vs dGPU
        let dev_dir = Path::new("/sys/class/drm")
            .join(format!("renderD{drm_render_minor}"))
            .join("device");
        let drm_vram_total = read_u64_sysfs(&dev_dir.join("mem_info_vram_total"));
        let drm_gtt_total = read_u64_sysfs(&dev_dir.join("mem_info_gtt_total"));
        let has_vram_vendor = fs::read_to_string(dev_dir.join("mem_info_vram_vendor"))
            .ok()
            .is_some_and(|s| !s.trim().is_empty());

        let mut kfd_vram_bytes = 0u64;
        if let Ok(banks) = fs::read_dir(node_path.join("mem_banks")) {
            for b in banks.flatten() {
                let bprops = parse_kfd_kv(&b.path().join("properties"));
                let heap = get_kfd_prop(&bprops, "heap_type");
                if heap == 1 || heap == 2 {
                    kfd_vram_bytes += get_kfd_prop(&bprops, "size_in_bytes");
                }
            }
        }

        let is_apu = classify_amd_is_apu(has_vram_vendor, kfd_vram_bytes, drm_vram_total);
        let vram_bytes = if is_apu {
            let combined = drm_vram_total.saturating_add(drm_gtt_total);
            if combined > 0 { combined } else { kfd_vram_bytes }
        } else if drm_vram_total > 0 {
            drm_vram_total
        } else {
            kfd_vram_bytes
        };
        let vram_gb = if vram_bytes > 0 {
            Some(((vram_bytes as f64) / (1024.0 * 1024.0 * 1024.0)).round().max(1.0) as u64)
        } else {
            None
        };

        let name = fs::read_to_string(dev_dir.join("product_name"))
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("AMD Radeon ({model})"));

        let has_display = render_node_has_connected_display(drm_render_minor);
        let mut extra_tags = vec!["kfd".to_string()];
        if is_apu {
            extra_tags.push("apu".to_string());
        } else {
            extra_tags.push("dgpu".to_string());
        }

        gpus.push((
            drm_render_minor,
            DetectedGpu {
                vendor: vendor.to_string(),
                family,
                uarch,
                model,
                name,
                cu_count: Some(cu_count),
                vram_gb,
                unified_mem: Some(is_apu),
                has_display: Some(has_display),
                pci_bus_id: Some(pci_bus_id),
                render_minor: Some(drm_render_minor),
                extra_tags,
            },
        ));
    }

    gpus.sort_by_key(|(minor, _)| *minor);
    gpus.into_iter().map(|(_, g)| g).collect()
}

#[cfg(target_os = "linux")]
fn discover_nvidia_gpus() -> Vec<DetectedGpu> {
    let Ok(out) = StdCommand::new("nvidia-smi")
        .args([
            "--query-gpu=name,compute_cap,memory.total,pci.bus_id",
            "--format=csv,noheader,nounits",
        ])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let mut gpus = Vec::new();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let parts: Vec<&str> = line.split(',').map(|s| s.trim()).collect();
        if parts.len() < 4 {
            continue;
        }
        let name = parts[0].to_string();
        let (vendor, family, uarch, model) = classify_nvidia_compute_cap(parts[1]);
        let vram_gb = parts[2]
            .parse::<f64>()
            .ok()
            .map(|mib| (mib / 1024.0).round().max(1.0) as u64);
        // Normalize nvidia-smi bus ID (e.g. 00000000:01:00.0 -> 0000:01:00.0)
        let raw_bus = parts[3].to_ascii_lowercase();
        let pci_bus_id = if raw_bus.len() == 16 && raw_bus.starts_with("0000") {
            raw_bus[4..].to_string()
        } else {
            raw_bus
        };
        gpus.push(DetectedGpu {
            vendor: vendor.to_string(),
            family,
            uarch,
            model,
            name,
            cu_count: None,
            vram_gb,
            unified_mem: Some(false),
            has_display: None,
            pci_bus_id: Some(pci_bus_id),
            render_minor: None,
            extra_tags: vec!["cuda".to_string(), "dgpu".to_string()],
        });
    }
    gpus
}

#[cfg(target_os = "linux")]
fn discover_drm_fallback_gpus(seen_pci: &[String]) -> Vec<DetectedGpu> {
    let Ok(entries) = fs::read_dir("/sys/class/drm") else {
        return Vec::new();
    };
    let mut gpus: Vec<(u32, DetectedGpu)> = Vec::new();

    for entry in entries.flatten() {
        let fname = entry.file_name();
        let Some(fname_s) = fname.to_str() else { continue };
        let Some(minor_s) = fname_s.strip_prefix("renderD") else {
            continue;
        };
        let Ok(minor) = minor_s.parse::<u32>() else {
            continue;
        };

        let dev_dir = entry.path().join("device");
        let pci_bus_id = fs::read_link(&dev_dir)
            .ok()
            .and_then(|p| p.file_name().map(|n| n.to_string_lossy().to_ascii_lowercase()));
        if let Some(ref bus) = pci_bus_id {
            if seen_pci.contains(bus) {
                continue;
            }
        }

        let Ok(vendor_hex) = fs::read_to_string(dev_dir.join("vendor")) else {
            continue;
        };
        let device_hex = fs::read_to_string(dev_dir.join("device")).unwrap_or_default();
        let (vendor, family, uarch, model) = match vendor_hex.trim() {
            "0x8086" => classify_intel_pci_device(&device_hex),
            "0x1002" => (
                "amd",
                "amdgpu".to_string(),
                "amdgpu".to_string(),
                device_hex.trim().to_ascii_lowercase(),
            ),
            "0x10de" => (
                "nvidia",
                "nvidia".to_string(),
                "nvidia".to_string(),
                device_hex.trim().to_ascii_lowercase(),
            ),
            _ => continue,
        };

        let name = fs::read_to_string(dev_dir.join("product_name"))
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("{} GPU ({})", vendor.to_uppercase(), model));

        gpus.push((
            minor,
            DetectedGpu {
                vendor: vendor.to_string(),
                family,
                uarch,
                model,
                name,
                cu_count: None,
                vram_gb: None,
                unified_mem: None,
                has_display: Some(render_node_has_connected_display(minor)),
                pci_bus_id,
                render_minor: Some(minor),
                extra_tags: Vec::new(),
            },
        ));
    }

    gpus.sort_by_key(|(m, _)| *m);
    gpus.into_iter().map(|(_, g)| g).collect()
}

/// Configure a child command to run in its own process group so the entire
/// process tree can be terminated cleanly on timeout, kill, or session suspend.
pub fn configure_process_group(cmd: &mut Command) {
    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Terminate an entire process group gracefully (SIGTERM), then forcefully (SIGKILL).
pub fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    unsafe {
        let pgid = -(pid as libc::pid_t);
        libc::kill(pgid, libc::SIGTERM);
        std::thread::sleep(std::time::Duration::from_millis(150));
        libc::kill(pgid, libc::SIGKILL);
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

/// Build a shell invocation that executes `user_cmd` and writes final `pwd` and
/// null-delimited `env -0` into `state_file` upon exit while preserving `$?`.
pub fn build_stateful_shell(user_cmd: &str, state_file: &Path) -> (String, Vec<String>) {
    #[cfg(unix)]
    {
        let shell = if Path::new("/bin/bash").exists() {
            "/bin/bash".to_string()
        } else {
            "sh".to_string()
        };
        let state_path_str = state_file.to_string_lossy();
        let script = format!(
            "__outpost_save_state() {{\n  __ec=$?\n  {{ printf '%s\\0' \"$PWD\"; env -0; }} > \"$__OUTPOST_STATE_FILE\" 2>/dev/null || true\n  exit $__ec\n}}\ntrap __outpost_save_state EXIT\nexport __OUTPOST_STATE_FILE='{}'\n{}",
            state_path_str.replace('\'', "'\"'\"'"),
            user_cmd
        );
        (shell, vec!["-c".to_string(), script])
    }
    #[cfg(windows)]
    {
        let _ = state_file;
        (
            "powershell".to_string(),
            vec![
                "-NoProfile".to_string(),
                "-Command".to_string(),
                user_cmd.to_string(),
            ],
        )
    }
}

/// Parse state snapshot written by `build_stateful_shell`:
/// First NUL-terminated entry is `PWD`, followed by `KEY=VALUE` entries from `env -0`.
pub fn parse_state_snapshot(bytes: &[u8]) -> Option<(String, BTreeMap<String, String>)> {
    if bytes.is_empty() {
        return None;
    }
    let mut parts = bytes.split(|&b| b == 0);
    let cwd_bytes = parts.next()?;
    if cwd_bytes.is_empty() {
        return None;
    }
    let cwd = String::from_utf8_lossy(cwd_bytes).to_string();
    let mut env = BTreeMap::new();
    for entry in parts {
        if entry.is_empty() {
            continue;
        }
        if let Some(eq_pos) = entry.iter().position(|&b| b == b'=') {
            let key = String::from_utf8_lossy(&entry[..eq_pos]).to_string();
            let val = String::from_utf8_lossy(&entry[eq_pos + 1..]).to_string();
            if matches!(
                key.as_str(),
                "_" | "SHLVL" | "PWD" | "OLDPWD" | "__OUTPOST_STATE_FILE" | "PIPESTATUS"
            ) || key.starts_with("BASH_FUNC_")
            {
                continue;
            }
            env.insert(key, val);
        }
    }
    Some((cwd, env))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_amd_gfx_version() {
        assert_eq!(
            classify_amd_gfx_version(110500),
            ("amd", "rdna".into(), "rdna35".into(), "gfx1150".into())
        );
        assert_eq!(
            classify_amd_gfx_version(110501),
            ("amd", "rdna".into(), "rdna35".into(), "gfx1151".into())
        );
        assert_eq!(
            classify_amd_gfx_version(120001),
            ("amd", "rdna".into(), "rdna4".into(), "gfx1201".into())
        );
        assert_eq!(
            classify_amd_gfx_version(110000),
            ("amd", "rdna".into(), "rdna3".into(), "gfx1100".into())
        );
        assert_eq!(
            classify_amd_gfx_version(90010),
            ("amd", "cdna".into(), "cdna2".into(), "gfx90a".into())
        );
        assert_eq!(
            classify_amd_gfx_version(90402),
            ("amd", "cdna".into(), "cdna3".into(), "gfx942".into())
        );
    }

    #[test]
    fn test_classify_amd_is_apu() {
        // Real discrete gfx1201 (32 GiB R9700): has mem_info_vram_vendor, KFD bank == DRM VRAM
        assert!(!classify_amd_is_apu(true, 34_208_743_424, 34_208_743_424));
        assert!(!classify_amd_is_apu(false, 34_208_743_424, 34_208_743_424));
        // Real Strix Point APU (gfx1150): no vram_vendor, KFD bank (128 GiB TTM) > DRM carveout (4 GiB)
        assert!(classify_amd_is_apu(false, 137_438_953_472, 4_294_967_296));
        // Older APU with no heap_type=1|2 bank
        assert!(classify_amd_is_apu(false, 0, 536_870_912));
    }

    #[test]
    fn test_classify_nvidia_and_intel() {
        assert_eq!(
            classify_nvidia_compute_cap("8.9"),
            ("nvidia", "ada".into(), "sm89".into(), "sm_89".into())
        );
        assert_eq!(
            classify_nvidia_compute_cap("12.0"),
            ("nvidia", "blackwell".into(), "sm120".into(), "sm_120".into())
        );
        assert_eq!(
            classify_intel_pci_device("0xe20b\n"),
            ("intel", "xe".into(), "xe2_hpg".into(), "0xe20b".into())
        );
    }
}
