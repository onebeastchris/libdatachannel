// Test-only probe for opencollab-incubator/libdatachannel#7, not for merging.
// Sends data between two local peers and checks the per-association recovery counters
// against usrsctp's global counters, which are incremented right beside them.
#include "rtc/rtc.hpp"

#include <usrsctp.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <thread>

using namespace rtc;
using namespace std;

static bool check(bool ok, const char *what) {
	cout << (ok ? "PASS " : "FAIL ") << what << endl;
	return ok;
}

int main(int argc, char **argv) {
	const bool lossy = argc > 1 && string(argv[1]) == "lossy";
	const bool unreliable = argc > 2 && string(argv[2]) == "unreliable";
	InitLogger(LogLevel::Warning);

	PeerConnection pc1, pc2;
	pc1.onLocalDescription([&](Description d) { pc2.setRemoteDescription(string(d)); });
	pc1.onLocalCandidate([&](Candidate c) { pc2.addRemoteCandidate(string(c)); });
	pc2.onLocalDescription([&](Description d) { pc1.setRemoteDescription(string(d)); });
	pc2.onLocalCandidate([&](Candidate c) { pc1.addRemoteCandidate(string(c)); });

	atomic<int> received = 0;
	shared_ptr<DataChannel> dc2;
	pc2.onDataChannel([&](shared_ptr<DataChannel> dc) {
		dc->onMessage([&](variant<binary, string>) { ++received; });
		atomic_store(&dc2, dc);
	});

	DataChannelInit init;
	if (unreliable) {
		init.reliability.unordered = true;
		init.reliability.maxRetransmits = 0;
	}
	auto dc1 = pc1.createDataChannel("probe", init);
	for (int i = 0; i < 20 && (!atomic_load(&dc2) || !dc1->isOpen()); ++i)
		this_thread::sleep_for(500ms);
	if (!dc1->isOpen()) {
		cout << "FAIL not connected" << endl;
		return 1;
	}

	const int count = 3000;
	binary payload(1000, byte(0x42));
	dc1->setBufferedAmountLowThreshold(64 * 1024);
	for (int i = 0; i < count; ++i) {
		while (dc1->bufferedAmount() > 256 * 1024)
			this_thread::sleep_for(1ms);
		dc1->send(payload);
	}
	for (int i = 0; i < 300 && (unreliable ? false : received < count); ++i)
		this_thread::sleep_for(100ms);
	this_thread::sleep_for(3s); // let the last SACKs and retransmissions settle

	auto s1 = pc1.sctpStats();
	auto s2 = pc2.sctpStats();
	struct sctpstat g = {};
	usrsctp_get_stat(&g);
	if (!s1 || !s2) {
		cout << "FAIL no stats" << endl;
		return 1;
	}

	cout << "mode=" << (lossy ? "lossy" : "clean") << (unreliable ? " unreliable" : " reliable")
	     << " received=" << received << "/" << count << endl;
	for (auto [name, s] : {pair{"sender  ", *s1}, pair{"receiver", *s2}})
		cout << name << " fastRetransmits=" << s.fastRetransmits
		     << " retransmittedChunks=" << s.retransmittedChunks << " gapSacks=" << s.gapSacks
		     << " duplicateTsnsReceived=" << s.duplicateTsnsReceived
		     << " dataTimeouts=" << s.dataTimeouts << endl;
	cout << "global   sendfastretrans=" << g.sctps_sendfastretrans
	     << " sendretransdata=" << g.sctps_sendretransdata
	     << " slowpath_sack=" << g.sctps_slowpath_sack << " recvdupdata=" << g.sctps_recvdupdata
	     << endl;

	bool ok = true;
	ok &= check(s1->fastRetransmits + s2->fastRetransmits == g.sctps_sendfastretrans,
	            "fastRetransmits sum matches sctps_sendfastretrans");
	ok &= check(s1->retransmittedChunks + s2->retransmittedChunks == g.sctps_sendretransdata,
	            "retransmittedChunks sum matches sctps_sendretransdata");
	ok &= check(s1->gapSacks + s2->gapSacks <= g.sctps_slowpath_sack,
	            "gapSacks sum is at most sctps_slowpath_sack");
	if (!lossy)
		ok &= check(s1->gapSacks + s2->gapSacks == 0, "no gap SACKs on a clean link");
	ok &= check(s1->duplicateTsnsReceived + s2->duplicateTsnsReceived == g.sctps_recvdupdata,
	            "duplicateTsnsReceived sum matches sctps_recvdupdata");
	if (!unreliable)
		ok &= check(received == count, "every message arrived");
	if (lossy && !unreliable) {
		ok &= check(s1->retransmittedChunks > 0, "sender retransmitted under loss");
		ok &= check(s1->fastRetransmits > 0, "sender fast-retransmitted under loss");
		ok &= check(s1->gapSacks > 0, "sender saw gap SACKs under loss");
	if (lossy && unreliable)
		ok &= check(s1->gapSacks > 0, "sender saw gap SACKs under loss on an unreliable channel");
		ok &= check(s1->retransmittedChunks >= s1->fastRetransmits,
		            "retransmittedChunks >= fastRetransmits");
	}

	pc1.close();
	pc2.close();
	this_thread::sleep_for(1s);
	return ok ? 0 : 1;
}
